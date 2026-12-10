from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

from procurex.storage import s3


class BudgetExhaustedError(RuntimeError):
    """Raised when daily request budget is exhausted."""


class RateLimitCooldownError(RuntimeError):
    """Raised when upstream rate-limit cooldown is active."""

    def __init__(self, message: str, *, cooldown_until: datetime | None = None) -> None:
        super().__init__(message)
        self.cooldown_until = cooldown_until


def _budget_key(source: str, entity: str, date_utc: str) -> str:
    return f"manifests/source={source}/entity={entity}/request_budget/date={date_utc}.json"


def _now() -> datetime:
    return datetime.now(UTC)


def _parse_dt(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.astimezone(UTC) if value.tzinfo else value.replace(tzinfo=UTC)
    if isinstance(value, str):
        try:
            dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
        return dt.astimezone(UTC) if dt.tzinfo else dt.replace(tzinfo=UTC)
    return None


def _next_utc_midnight(now: datetime | None = None) -> datetime:
    now = now or _now()
    tomorrow = now + timedelta(days=1)
    return tomorrow.replace(hour=0, minute=0, second=0, microsecond=0)


def load_budget(source: str, entity: str, date_utc: str) -> dict[str, Any] | None:
    """Load daily request budget ledger from S3.

    Returns None when ledger does not exist.
    """
    key = _budget_key(source, entity, date_utc)
    if not s3.object_exists(key):
        return None
    return s3.download_json(key)


def save_budget(source: str, entity: str, date_utc: str, state: dict[str, Any]) -> str:
    """Persist daily request budget ledger to S3."""
    key = _budget_key(source, entity, date_utc)
    return s3.upload_json(key, state)


def initialize_budget(
    *,
    source: str,
    entity: str,
    date_utc: str,
    budget: int,
    run_id: str | None = None,
) -> dict[str, Any]:
    """Create initial budget ledger state."""
    now = _now().isoformat()
    return {
        "source": source,
        "entity": entity,
        "date": date_utc,
        "budget": int(budget),
        "attempted": 0,
        "remaining": int(budget),
        "cooldown_until": None,
        "last_status": None,
        "last_rate_limited_at": None,
        "last_run_id": run_id,
        "created_at": now,
        "updated_at": now,
    }


def get_active_cooldown(state: dict[str, Any] | None) -> datetime | None:
    """Return active cooldown datetime from ledger state, if any."""
    if not state:
        return None
    cooldown = _parse_dt(state.get("cooldown_until"))
    if cooldown is None:
        return None
    return cooldown if cooldown > _now() else None


def mark_rate_limited(
    *,
    source: str,
    entity: str,
    date_utc: str,
    budget: int,
    run_id: str,
    cooldown_until: datetime | None = None,
    status: int = 429,
) -> dict[str, Any]:
    """Mark upstream rate limit cooldown in daily ledger."""
    state = load_budget(source, entity, date_utc)
    if state is None:
        state = initialize_budget(source=source, entity=entity, date_utc=date_utc, budget=budget, run_id=run_id)
    state["budget"] = int(budget)
    if cooldown_until is None:
        cooldown_until = _next_utc_midnight()
    state["cooldown_until"] = cooldown_until.astimezone(UTC).isoformat() if isinstance(cooldown_until, datetime) else str(cooldown_until)
    state["last_status"] = int(status)
    state["last_rate_limited_at"] = _now().isoformat()
    state["last_run_id"] = run_id
    state["remaining"] = 0
    state["updated_at"] = _now().isoformat()
    save_budget(source, entity, date_utc, state)
    return state


def reserve_attempt(
    *,
    source: str,
    entity: str,
    date_utc: str,
    budget: int,
    run_id: str,
) -> dict[str, Any]:
    """Reserve one HTTP attempt before request is sent.

    This must be called before each request attempt, including retries, because
    failed requests may still consume upstream quota.

    Returns:
        Updated budget state.

    Raises:
        RateLimitCooldownError: If upstream rate-limit cooldown is active.
        BudgetExhaustedError: If daily budget is exhausted.
    """
    state = load_budget(source, entity, date_utc)
    if state is None:
        state = initialize_budget(source=source, entity=entity, date_utc=date_utc, budget=budget, run_id=run_id)

    # Clear expired cooldown.
    cooldown_until = _parse_dt(state.get("cooldown_until"))
    if cooldown_until is not None and cooldown_until <= _now():
        state["cooldown_until"] = None
        cooldown_until = None
    if cooldown_until is not None:
        raise RateLimitCooldownError(
            f"Upstream rate limit cooldown active until {cooldown_until.isoformat()} for {source}/{entity} on {date_utc}",
            cooldown_until=cooldown_until,
        )

    # If operator changes budget, keep attempted but refresh total/remaining.
    state["budget"] = int(budget)
    attempted = int(state.get("attempted", 0))
    remaining = int(budget) - attempted
    if remaining <= 0:
        state["remaining"] = 0
        state["updated_at"] = _now().isoformat()
        save_budget(source, entity, date_utc, state)
        raise BudgetExhaustedError(f"Daily request budget exhausted for {source}/{entity} on {date_utc}")

    state["attempted"] = attempted + 1
    state["remaining"] = int(budget) - state["attempted"]
    state["last_run_id"] = run_id
    state["updated_at"] = _now().isoformat()
    if state.get("cooldown_until") in (None, ""):
        state["cooldown_until"] = None
    save_budget(source, entity, date_utc, state)
    return state
