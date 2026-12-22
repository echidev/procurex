"""Configuration loader for PROCUREX runtime and architecture YAML files.

Loads ``config/config.yaml`` and ``config/arch.yaml`` from the project root.
Environment variables override YAML values for secrets and deployment-specific
settings (for example ``SAM_API_KEY`` and ``S3_BUCKET``).
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import yaml


class ConfigError(RuntimeError):
    """Raised when configuration is missing or invalid."""


def _project_root() -> Path:
    return Path(__file__).resolve().parents[3]


def _load_yaml(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    with path.open("r", encoding="utf-8") as handle:
        data = yaml.safe_load(handle) or {}
    if not isinstance(data, dict):
        raise ConfigError(f"Configuration file must contain a mapping: {path}")
    return data


def _merged_section(yaml_section: dict[str, Any], env_map: dict[str, str]) -> dict[str, Any]:
    merged = dict(yaml_section)
    for yaml_key, env_name in env_map.items():
        env_value = os.environ.get(env_name)
        if env_value is not None and env_value != "":
            merged[yaml_key] = env_value
    return merged


class AppConfig:
    """Application configuration loaded from YAML with environment overrides."""

    def __init__(self, root: Path | None = None) -> None:
        self.root = root or _project_root()
        self._config = _load_yaml(self.root / "config" / "config.yaml")
        self._arch = _load_yaml(self.root / "config" / "arch.yaml")

    @property
    def raw(self) -> dict[str, Any]:
        return dict(self._config)

    @property
    def arch(self) -> dict[str, Any]:
        return dict(self._arch)

    @property
    def s3(self) -> dict[str, Any]:
        section = self._config.get("s3", {})
        if not isinstance(section, dict):
            raise ConfigError("config.yaml: s3 section must be a mapping")
        merged = _merged_section(section, {"bucket": "S3_BUCKET", "region": "AWS_DEFAULT_REGION"})
        return merged

    @property
    def aws(self) -> dict[str, Any]:
        section = self._config.get("aws", {})
        if not isinstance(section, dict):
            raise ConfigError("config.yaml: aws section must be a mapping")
        return _merged_section(section, {"default_region": "AWS_DEFAULT_REGION"})

    @property
    def sam(self) -> dict[str, Any]:
        section = self._config.get("sam", {})
        if not isinstance(section, dict):
            raise ConfigError("config.yaml: sam section must be a mapping")
        return _merged_section(section, {
            "request_delay_seconds": "SAM_REQUEST_DELAY_SECONDS",
            "max_requests_per_run": "SAM_MAX_REQUESTS_PER_RUN",
            "daily_request_budget": "SAM_DAILY_REQUEST_BUDGET",
            "max_retry_wait_seconds": "SAM_MAX_RETRY_WAIT_SECONDS",
        })

    @property
    def databricks(self) -> dict[str, Any]:
        section = self._config.get("databricks", {})
        if not isinstance(section, dict):
            raise ConfigError("config.yaml: databricks section must be a mapping")
        return _merged_section(
            section,
            {
                "host": "DATABRICKS_HOST",
                "warehouse_id": "DATABRICKS_WAREHOUSE_ID",
                "profile": "DATABRICKS_PROFILE",
                "catalog": "DATABRICKS_CATALOG",
            },
        )

    def get_databricks_host(self) -> str | None:
        value = self.databricks.get("host")
        return str(value).strip().rstrip("/") if value else None

    def get_databricks_warehouse_id(self) -> str | None:
        value = self.databricks.get("warehouse_id")
        return str(value).strip() if value else None

    def get_databricks_profile(self) -> str | None:
        value = self.databricks.get("profile")
        return str(value).strip() if value else None

    def get_databricks_catalog(self) -> str:
        value = self.databricks.get("catalog") or "procurex"
        return str(value).strip()

    @property
    def usaspending(self) -> dict[str, Any]:
        section = self._config.get("usaspending", {})
        if not isinstance(section, dict):
            raise ConfigError("config.yaml: usaspending section must be a mapping")
        return dict(section)

    @property
    def ingest(self) -> dict[str, Any]:
        section = self._config.get("ingest", {})
        if not isinstance(section, dict):
            raise ConfigError("config.yaml: ingest section must be a mapping")
        return dict(section)

    def get_s3_bucket(self) -> str:
        bucket = self.s3.get("bucket")
        if not bucket:
            raise ConfigError("S3 bucket not configured. Set S3_BUCKET or config.yaml s3.bucket.")
        return str(bucket)

    def get_s3_region(self) -> str:
        return str(self.s3.get("region") or self.aws.get("default_region") or "us-east-1")

    def get_sam_api_key(self) -> str:
        env_name = str(self.sam.get("api_key_env") or "SAM_API_KEY")
        api_key = os.environ.get(env_name)
        if not api_key:
            raise ConfigError(f"{env_name} environment variable is required")
        return api_key

    def get_sam_page_size(self) -> int:
        value = int(self.sam.get("page_size", 1000))
        if value <= 0 or value > 1000:
            raise ConfigError("config.yaml: sam.page_size must be between 1 and 1000")
        return value

    def get_sam_max_pages(self) -> int:
        value = int(self.sam.get("max_pages", 50))
        if value <= 0:
            raise ConfigError("config.yaml: sam.max_pages must be > 0")
        return value

    def get_sam_base_url(self) -> str:
        return str(self.sam.get("base_url", "https://api.sam.gov/opportunities/v2/search"))

    def get_sam_incremental_overlap_days(self) -> int:
        value = int(self.sam.get("incremental_overlap_days", 1))
        if value < 0:
            raise ConfigError("config.yaml: sam.incremental_overlap_days must be >= 0")
        return value

    def get_sam_naics(self) -> str | None:
        value = self.sam.get("naics", self.ingest.get("naics"))
        if value is None or value == "":
            return None
        return str(value)

    def get_sam_max_window_days(self) -> int:
        value = int(self.sam.get("max_window_days", 365))
        if value <= 0:
            raise ConfigError("config.yaml: sam.max_window_days must be > 0")
        return value

    def get_sam_max_requests_per_run(self) -> int:
        value = int(self.sam.get("max_requests_per_run", self.get_sam_max_pages()))
        if value <= 0:
            raise ConfigError("config.yaml: sam.max_requests_per_run must be > 0")
        return value

    def get_sam_user_agent(self) -> str:
        return str(self.sam.get("user_agent", "PROCUREX/0.1.0"))

    def get_sam_request_delay_seconds(self) -> float:
        value = float(self.sam.get("request_delay_seconds", 1.0))
        if value < 0:
            raise ConfigError("config.yaml: sam.request_delay_seconds must be >= 0")
        return value

    def get_sam_max_retry_wait_seconds(self) -> float:
        value = float(self.sam.get("max_retry_wait_seconds", 60.0))
        if value <= 0:
            raise ConfigError("config.yaml: sam.max_retry_wait_seconds must be > 0")
        return value

    def get_sam_max_rate_limit_cooldown_seconds(self) -> int:
        value = int(self.sam.get("max_rate_limit_cooldown_seconds", 3600))
        if value < 60:
            raise ConfigError("config.yaml: sam.max_rate_limit_cooldown_seconds must be >= 60")
        return value

    def get_sam_daily_request_budget(self) -> int:
        value = int(self.sam.get("daily_request_budget", 10))
        if value <= 0:
            raise ConfigError("config.yaml: sam.daily_request_budget must be > 0")
        return value

    def get_usaspending_page_size(self) -> int:
        return int(self.usaspending.get("page_size", 100))

    def get_usaspending_date_type(self) -> str:
        return str(self.usaspending.get("date_type", "last_modified_date"))

    def get_usaspending_max_window_days(self) -> int:
        value = int(self.usaspending.get("max_window_days", 365))
        if value <= 0:
            raise ConfigError("config.yaml: usaspending.max_window_days must be > 0")
        return value

    def get_usaspending_max_pages(self) -> int:
        return int(self.usaspending.get("max_pages", 100))

    def get_usaspending_request_delay_seconds(self) -> float:
        """Return the pause applied between consecutive USAspending page requests.

        Rate-limits pagination to avoid overloading the upstream API, which has
        returned HTTP 503 under unthrottled bursts of heavy 365-day queries.

        Returns:
            Non-negative delay in seconds. Defaults to ``1.0``.

        Raises:
            ConfigError: If the configured value is negative.
        """
        value = float(self.usaspending.get("request_delay_seconds", 1.0))
        if value < 0:
            raise ConfigError("config.yaml: usaspending.request_delay_seconds must be >= 0")
        return value

    def get_usaspending_circuit_breaker_5xx_limit(self) -> int:
        """Return the consecutive 5xx threshold that trips the circuit breaker.

        After this many consecutive exhausted 5xx responses the extractor pauses
        for :meth:`get_usaspending_circuit_breaker_cooldown_seconds` before
        issuing further requests.

        Returns:
            A positive integer. Defaults to ``5``.

        Raises:
            ConfigError: If the configured value is not positive.
        """
        value = int(self.usaspending.get("circuit_breaker_5xx_limit", 5))
        if value <= 0:
            raise ConfigError("config.yaml: usaspending.circuit_breaker_5xx_limit must be > 0")
        return value

    def get_usaspending_circuit_breaker_cooldown_seconds(self) -> float:
        """Return the cooldown applied after the 5xx circuit breaker trips.

        Returns:
            A positive cooldown duration in seconds. Defaults to ``60.0``.

        Raises:
            ConfigError: If the configured value is not positive.
        """
        value = float(self.usaspending.get("circuit_breaker_cooldown_seconds", 60.0))
        if value <= 0:
            raise ConfigError("config.yaml: usaspending.circuit_breaker_cooldown_seconds must be > 0")
        return value

    def get_usaspending_incremental_overlap_days(self) -> int:
        return int(self.usaspending.get("incremental_overlap_days", 7))

    def get_usaspending_transaction_url(self) -> str:
        return str(
            self.usaspending.get(
                "transaction_url",
                "https://api.usaspending.gov/api/v2/search/spending_by_transaction/",
            )
        )

    def get_usaspending_award_url(self) -> str:
        return str(
            self.usaspending.get(
                "award_url",
                "https://api.usaspending.gov/api/v2/search/spending_by_award/",
            )
        )

    def get_ingest_mode(self) -> str:
        return str(self.ingest.get("mode", "initial"))

    def get_ingest_window_start(self) -> str | None:
        value = self.ingest.get("window_start")
        return None if value in (None, "") else str(value)

    def get_ingest_window_end(self) -> str | None:
        value = self.ingest.get("window_end")
        return None if value in (None, "") else str(value)

    def get_sam_window_start(self) -> str | None:
        value = self.ingest.get("sam_window_start", self.ingest.get("window_start"))
        return None if value in (None, "") else str(value)

    def get_sam_window_end(self) -> str | None:
        value = self.ingest.get("sam_window_end", self.ingest.get("window_end"))
        return None if value in (None, "") else str(value)

    def get_usaspending_window_start(self) -> str | None:
        value = self.ingest.get("usaspending_window_start", self.ingest.get("window_start"))
        return None if value in (None, "") else str(value)

    def get_usaspending_window_end(self) -> str | None:
        value = self.ingest.get("usaspending_window_end", self.ingest.get("window_end"))
        return None if value in (None, "") else str(value)

    def get_ingest_filters(self) -> dict[str, Any]:
        value = self.ingest.get("filters", {})
        if not isinstance(value, dict):
            raise ConfigError("config.yaml: ingest.filters must be a mapping")
        return dict(value)


_DEFAULT_CONFIG: AppConfig | None = None


def get_config(root: Path | None = None) -> AppConfig:
    """Return cached application config.

    Args:
        root: Optional project root override. When provided, bypasses cache and
            loads config from that root.

    Returns:
        Loaded :class:`AppConfig`.
    """
    global _DEFAULT_CONFIG
    if root is not None:
        return AppConfig(root=root)
    if _DEFAULT_CONFIG is None:
        _DEFAULT_CONFIG = AppConfig()
    return _DEFAULT_CONFIG


def reset_config_cache() -> None:
    """Clear cached config (useful for tests)."""
    global _DEFAULT_CONFIG
    _DEFAULT_CONFIG = None
