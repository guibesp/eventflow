"""Validate supported event envelopes without leaking payloads into error messages."""

from __future__ import annotations

import hashlib
import json
import re
import sys
from copy import deepcopy
from datetime import datetime
from functools import lru_cache
from pathlib import Path
from typing import Any
from uuid import UUID

from jsonschema import Draft202012Validator, FormatChecker


class ContractError(ValueError):
    """A stable, safe-to-log contract rejection category."""

    def __init__(self, code: str = "invalid_event") -> None:
        self.code = code
        super().__init__(code)


def parse_timestamp(value: str) -> datetime:
    """Parse the RFC3339 subset used by the public event contract."""
    if not isinstance(value, str) or not re.fullmatch(
        r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)",
        value,
    ):
        raise ValueError("timestamp_requires_offset")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.utcoffset() is None:
        raise ValueError("timestamp_requires_offset")
    return parsed


@lru_cache(maxsize=2)
def _validator(version: int) -> Draft202012Validator:
    source = Path(__file__).resolve().parents[2] / "schemas"
    installed = Path(sys.prefix) / "share" / "eventflow" / "schemas"
    directory = source if (source / f"event-v{version}.json").is_file() else installed
    schema = json.loads((directory / f"event-v{version}.json").read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(schema)
    checker = FormatChecker()

    @checker.checks("date-time", raises=(ValueError, TypeError))
    def timestamp(value: Any) -> bool:
        if not isinstance(value, str):
            return True  # The schema type assertion owns non-string rejection.
        parse_timestamp(value)
        return True

    @checker.checks("uuid", raises=(ValueError, TypeError, AttributeError))
    def uuid(value: Any) -> bool:
        if not isinstance(value, str):
            return True
        return str(UUID(value)) == value

    return Draft202012Validator(schema, format_checker=checker)


def validate(raw: dict[str, Any]) -> dict[str, Any]:
    """Return an independent event copy only after all assertions pass."""
    if not isinstance(raw, dict):
        raise ContractError()
    version = raw.get("schema_version")
    if type(version) is not int or version not in (1, 2):
        raise ContractError("unsupported_schema")
    if next(_validator(version).iter_errors(raw), None) is not None:
        raise ContractError()
    if (
        raw["event_type"] == "customer.registered"
        and raw["entity_id"] != raw["payload"]["customer_id"]
    ):
        raise ContractError()
    return deepcopy(raw)


def canonical_hash(event: dict[str, Any]) -> str:
    """Fingerprint immutable event content; receive time belongs to delivery metadata."""
    canonical = {key: value for key, value in event.items() if key != "received_at"}
    serialized = json.dumps(canonical, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()
