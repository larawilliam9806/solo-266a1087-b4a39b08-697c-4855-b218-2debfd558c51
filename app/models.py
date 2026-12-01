"""Wire format for a reported segment and the in-memory state of a trace."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set

from pydantic import AliasChoices, BaseModel, ConfigDict, Field, model_validator


class SpanIn(BaseModel):
    """One segment reported by the gateway or a downstream service.

    ``request_start_ms`` belongs to the segment itself: reports may arrive out
    of order, so each segment's reporting deadline is measured from its own
    request start, never from when it happened to reach this service.
    """

    model_config = ConfigDict(populate_by_name=True, extra="ignore")

    trace_id: str = Field(
        ...,
        min_length=1,
        max_length=128,
        validation_alias=AliasChoices("trace_id", "traceId", "traceID"),
    )
    span_id: str = Field(
        ...,
        min_length=1,
        max_length=128,
        validation_alias=AliasChoices("span_id", "spanId", "spanID"),
    )
    parent_span_id: Optional[str] = Field(
        default=None,
        max_length=128,
        validation_alias=AliasChoices(
            "parent_span_id", "parentSpanId", "parentSpanID", "parent_id"
        ),
    )
    service: str = Field(default="unknown", max_length=128)
    name: str = Field(default="", max_length=256)
    # Epoch milliseconds when the request behind this segment started.
    request_start_ms: int = Field(
        ...,
        ge=0,
        validation_alias=AliasChoices(
            "request_start_ms", "requestStartMs", "start_time_ms", "startTimeMs"
        ),
    )
    duration_ms: int = Field(
        default=0,
        ge=0,
        validation_alias=AliasChoices("duration_ms", "durationMs"),
    )
    error: bool = False
    status_code: Optional[int] = Field(
        default=None,
        validation_alias=AliasChoices(
            "status_code", "statusCode", "http_status", "httpStatus"
        ),
    )
    attributes: Dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _normalize(self) -> "SpanIn":
        # A 5xx status is an error even if the reporter forgot the flag.
        if self.status_code is not None and self.status_code >= 500:
            self.error = True
        if self.parent_span_id == "":
            self.parent_span_id = None
        return self


@dataclass
class TraceState:
    """Staged segments of one trace plus per-trace bookkeeping."""

    trace_id: str
    # Spans accepted but not yet committed to the archive.
    staged: List[SpanIn] = field(default_factory=list)
    # Spans already committed to SQLite.
    written: Set[str] = field(default_factory=set)
    # Every span id ever accepted for this trace: the in-memory dedupe key.
    seen: Set[str] = field(default_factory=set)

    max_request_start_ms: int = 0
    first_seen_ms: int = 0

    has_error: bool = False
    error_spans: int = 0

    # True once SQLite holds this trace; the state then lives on to merge
    # late reports into the original archive until its window closes.
    archived: bool = False
    # Number of segments lost to capacity eviction earlier in this trace's
    # lifetime.
    dropped_spans: int = 0

    # Whether we asked the archive whether this trace already exists (it may
    # have been archived before a process restart).
    archive_checked: bool = False

    write_failed: bool = False
    retry_attempts: int = 0
    next_retry_ms: int = 0
    flushing: bool = False

    @property
    def dropped(self) -> bool:
        return self.dropped_spans > 0

    @property
    def staged_count(self) -> int:
        return len(self.staged)

    def observe_start(self, request_start_ms: int) -> None:
        if request_start_ms > self.max_request_start_ms:
            self.max_request_start_ms = request_start_ms

    def window_end(self, retention_ms: int) -> int:
        """Last moment a report for this trace can still join it."""
        return self.max_request_start_ms + retention_ms


@dataclass
class EvictedMarker:
    """Remembers that a trace lost staged segments, until its window closes."""

    expires_at_ms: int
    dropped_spans: int = 0
