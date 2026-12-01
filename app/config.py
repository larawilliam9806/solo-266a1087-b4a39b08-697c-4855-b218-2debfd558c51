"""Runtime configuration, read once from the environment."""

from __future__ import annotations

import os
from dataclasses import dataclass


def _int_env(name: str, default: int, minimum: int = 1) -> int:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        value = int(raw)
    except ValueError as exc:  # fail fast on a typo instead of defaulting
        raise ValueError(f"{name} must be an integer, got {raw!r}") from exc
    if value < minimum:
        raise ValueError(f"{name} must be >= {minimum}, got {value}")
    return value


@dataclass(frozen=True)
class Settings:
    db_path: str = "./data/traces.db"
    # How long a segment may be reported after the request it belongs to
    # started.  Measured per trace from the latest request start seen.
    retention_ms: int = 600_000
    # Staging capacity, counted in spans across all traces.
    max_staged_spans: int = 10_000
    sweep_interval_ms: int = 500
    retry_base_ms: int = 1_000
    retry_max_ms: int = 30_000

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            db_path=os.environ.get("TAIL_DB_PATH", cls.db_path),
            retention_ms=_int_env("TAIL_RETENTION_MS", cls.retention_ms),
            max_staged_spans=_int_env(
                "TAIL_MAX_STAGED_SPANS", cls.max_staged_spans
            ),
            sweep_interval_ms=_int_env(
                "TAIL_SWEEP_INTERVAL_MS", cls.sweep_interval_ms
            ),
            retry_base_ms=_int_env("TAIL_RETRY_BASE_MS", cls.retry_base_ms),
            retry_max_ms=_int_env("TAIL_RETRY_MAX_MS", cls.retry_max_ms),
        )
