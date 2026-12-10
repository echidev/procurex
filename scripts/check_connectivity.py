#!/usr/bin/env python3
"""Check connectivity to SAM.gov and USAspending APIs.

This script verifies that the public API endpoints are reachable (HTTP 200)
and reports basic metadata (record counts). It is intended for CI/CD health
checks or local development validation.

It respects the AGENTS.md security guidelines:
- API keys are never printed or logged.
- The SAM API key must be supplied via the SAM_API_KEY environment variable.
- No secrets are written to disk or committed.
"""

import os
import sys
import logging

from procurex.connectors.base import ConnectorError
from procurex.connectors.sam import SamConnector
from procurex.connectors.usaspending import UsaSpendingConnector

logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
log = logging.getLogger(__name__)


def main() -> int:
    print("Memeriksa konektivitas API...")

    sam_key = os.getenv("SAM_API_KEY")
    if not sam_key:
        log.error("SAM_API_KEY tidak ditemukan di environment.")
        return 1

    print("Memeriksa SAM.gov...")
    try:
        sam = SamConnector(api_key=sam_key)
        r = sam.health_check()
        log.info(
            "SAM.gov    : status=%s, totalRecords=%s",
            r["status"],
            r["totalRecords"],
        )
    except ConnectorError as exc:
        log.error("SAM.gov    : error -> %s", exc)
        return 1
    except Exception as exc:  # pragma: no cover
        log.error("SAM.gov    : error -> %s", exc)
        return 1

    print("Memeriksa USAspending...")
    try:
        usa = UsaSpendingConnector(entity="transactions")
        r = usa.health_check()
        log.info(
            "USAspending: status=%s, totalCount=%s",
            r["status"],
            r["totalCount"],
        )
    except ConnectorError as exc:
        log.error("USAspending: error -> %s", exc)
        return 1
    except Exception as exc:  # pragma: no cover
        log.error("USAspending: error -> %s", exc)
        return 1

    print("Selesai.")
    return 0


if __name__ == "__main__":
    sys.exit(main())