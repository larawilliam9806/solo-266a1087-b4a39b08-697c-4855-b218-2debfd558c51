"""In-memory tail-sampling bookkeeping and flush orchestration.

Design rules
------------
* A segment is admissible while ``now <= request_start_ms + retention``,
  measured from the start time carried by that segment.  Reports may arrive
  in any order; arrival order never decides retention.
* The first error segment for a trace triggers an immediate write of that
  trace together with every segment currently staged for it.
* After that the trace is *archived* but its in-memory state survives until
  its window closes, so later reports merge into the original archive row.
  ``(trace_id, span_id)`` dedupe (in memory and in SQLite) stores a span once.
* Staging capacity is counted in spans across all traces.  When it is
  exceeded, whole traces that have not seen an error are evicted; errored
  traces are never dropped for capacity.  An evicted trace is remembered
  until every admissible future report for it has passed, so if it later
  reports an error its archive is marked as having lost segments.
* A failed archive write restores the exact batch it snapshotted, so the
  reporter can retry inside the window; other traces are unaffected.
* The global lock is never held across SQLite I/O: a flush snapshots its
  batch under the lock, releases the lock for the write, and re-takes it to
  commit the result.  The snapshot frees staging capacity before disk I/O,
  so other traces can keep staging while a write is in progress.
"""

from __future__ import annotations

import threading
import time
from typing import Callable, Dict, Optional

from .config import Settings
from .models import EvictedMarker, SpanIn, TraceState
from .storage import ArchiveStore


def _now_ms() -> int:
    return int(time.time() * 1000)


class TailSampler:
    def __init__(
        self,
        store: ArchiveStore,
        settings: Settings,
        clock: Callable[[], int] = _now_ms,
    ) -> None:
        self._store = store
        self._settings = settings
        self._clock = clock
        self._lock = threading.RLock()
        self._traces: Dict[str, TraceState] = {}
        self._evicted: Dict[str, EvictedMarker] = {}
        self._staged_spans = 0
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self.last_error: Optional[str] = None
        # Optional attribution cache; notified only when a flush really
        # inserts new segments (duplicate reports change nothing).
        self._archive_listeners: list = []
        # Attributor instance, if wired up by the API layer.
        self.attributor = None

    def add_archive_listener(self, listener) -> None:
        """Register ``listener.trace_archived(trace_id, inserted)``."""
        self._archive_listeners.append(listener)

    # -- lifecycle -----------------------------------------------------------
    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(
            target=self._sweep_loop, name="tail-sweeper", daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        thread = self._thread
        if thread is not None:
            thread.join(timeout=5.0)
        self._thread = None

    def _sweep_loop(self) -> None:
        interval = max(0.01, self._settings.sweep_interval_ms / 1000.0)
        while not self._stop.wait(interval):
            try:
                self.sweep()
            except Exception as exc:  # a bad archive must not kill the sweeper
                self.last_error = f"sweep: {exc!r}"

    # -- ingest --------------------------------------------------------------
    def ingest(self, span: SpanIn) -> dict:
        """Stage one segment, then flush its trace if it is flushable."""
        now = self._clock()
        if now - span.request_start_ms > self._settings.retention_ms:
            # Outside this segment's own reporting deadline: it can never
            # join an archive.
            return {
                "trace_id": span.trace_id,
                "span_id": span.span_id,
                "status": "expired",
                "accepted": False,
                "expired": True,
            }

        need_archive_check = False
        with self._lock:
            trace = self._traces.get(span.trace_id)
            if trace is None:
                trace = self._create_state_locked(span.trace_id, now)

            if span.span_id in trace.seen:
                # A re-report never stores a second copy, but it is a good
                # moment to retry a write that previously failed.
                duplicate = True
            else:
                duplicate = False
                trace.seen.add(span.span_id)
                trace.staged.append(span)
                trace.observe_start(span.request_start_ms)
                self._staged_spans += 1
                if span.error:
                    trace.has_error = True
                    trace.error_spans += 1
                self._enforce_capacity_locked()
                if self._traces.get(span.trace_id) is not trace:
                    # This very report pushed the trace over the cap and the
                    # whole (error-free) chain was evicted.
                    return {
                        "trace_id": span.trace_id,
                        "span_id": span.span_id,
                        "status": "evicted",
                        "accepted": False,
                        "evicted": True,
                    }

            should_flush = bool(trace.staged) and (
                trace.has_error or trace.archived or duplicate
            )
            if (
                not trace.has_error
                and not trace.archived
                and not trace.archive_checked
            ):
                need_archive_check = True

        if need_archive_check:
            # The trace may have been archived before a restart.  This is a
            # single indexed read, done without the lock so staging and
            # writes of other traces never wait on it.
            exists = self._store.trace_exists(span.trace_id)
            with self._lock:
                trace.archive_checked = True
                if exists:
                    trace.archived = True
                    if trace.staged:
                        should_flush = True

        outcome = (
            self._flush_trace(trace, force=duplicate) if should_flush else None
        )
        result = {
            "trace_id": span.trace_id,
            "span_id": span.span_id,
            "status": "duplicate" if duplicate else "accepted",
            "accepted": True,
            "duplicate": duplicate,
            "archived": trace.archived,
            "dropped": trace.dropped,
        }
        if outcome is not None:
            result.update(outcome)
            if outcome.get("write_failed"):
                result["status"] = "write_failed"
        return result

    def _create_state_locked(self, trace_id: str, now: int) -> TraceState:
        trace = TraceState(trace_id=trace_id, first_seen_ms=now)
        marker = self._evicted.pop(trace_id, None)
        if marker is not None:
            # This chain lost segments to capacity eviction earlier; carry
            # that fact into the state that will archive its error.
            trace.dropped_spans = marker.dropped_spans
        self._traces[trace_id] = trace
        return trace

    # -- flushing ------------------------------------------------------------
    def _flush_trace(
        self, trace: TraceState, *, force: bool = False
    ) -> Optional[dict]:
        """Write staged spans of one trace until none are left.

        Only one flusher owns the trace at a time; spans arriving during a
        write are picked up by the next round.
        """
        last: Optional[dict] = None
        while True:
            with self._lock:
                if trace.flushing or not trace.staged:
                    return last
                if not (trace.has_error or trace.archived):
                    return last
                if (
                    not force
                    and trace.write_failed
                    and self._clock() < trace.next_retry_ms
                ):
                    # Respect the retry backoff for background retries;
                    # a caller-initiated re-report sets `force`.
                    return last
                batch = trace.staged
                trace.staged = []
                self._staged_spans -= len(batch)
                trace.flushing = True
                dropped_spans = trace.dropped_spans
                error_spans = trace.error_spans
                trace_id = trace.trace_id

            now = self._clock()
            try:
                inserted = self._store.write_trace(
                    trace_id,
                    batch,
                    dropped_spans=dropped_spans,
                    error_spans=error_spans,
                    archived_at_ms=now,
                )
                error: Optional[str] = None
            except Exception as exc:
                inserted = 0
                error = repr(exc)

            with self._lock:
                trace.flushing = False
                if error is None:
                    trace.archived = True
                    trace.write_failed = False
                    trace.retry_attempts = 0
                    trace.next_retry_ms = 0
                    trace.written.update(s.span_id for s in batch)
                    last = {
                        "archived": True,
                        "written": True,
                        "spans_written": len(batch),
                        "spans_inserted": inserted,
                        "dropped": trace.dropped,
                    }
                    if inserted > 0:
                        # New segments joined the archive: any cached
                        # attribution for this trace is stale.  Re-reports
                        # of spans already stored insert nothing and leave
                        # the cached result valid.
                        for listener in self._archive_listeners:
                            try:
                                listener.trace_archived(trace_id, inserted)
                            except Exception as exc:  # cache hooks must not break ingest
                                self.last_error = f"listener: {exc!r}"
                    if not trace.staged:
                        return last
                    continue  # spans arrived during the write

                # Put the snapshot back so the reporter can re-report and the
                # sweeper can retry; nothing has been written.
                trace.staged = batch + trace.staged
                self._staged_spans += len(batch)
                trace.write_failed = True
                trace.retry_attempts += 1
                trace.next_retry_ms = now + self._retry_delay_ms(trace)
                self.last_error = f"write {trace_id}: {error}"
                self._enforce_capacity_locked()
                return {
                    "archived": trace.archived,
                    "written": False,
                    "write_failed": True,
                    "write_error": error,
                    "retry": True,
                    "dropped": trace.dropped,
                }

    def _retry_delay_ms(self, trace: TraceState) -> int:
        base = self._settings.retry_base_ms
        cap = self._settings.retry_max_ms
        return min(cap, base * (2 ** max(0, trace.retry_attempts - 1)))

    # -- capacity ------------------------------------------------------------
    def _enforce_capacity_locked(self) -> None:
        cap = self._settings.max_staged_spans
        while self._staged_spans > cap:
            victim = self._pick_victim_locked()
            if victim is None:
                # Every staged trace has an error (or is being written):
                # dropping error data is worse than briefly exceeding the cap.
                return
            self._evict_locked(victim, self._clock())

    def _pick_victim_locked(self) -> Optional[TraceState]:
        candidates = [
            t
            for t in self._traces.values()
            if not t.has_error and not t.archived and not t.flushing and t.staged
        ]
        if not candidates:
            return None
        # Oldest chains go first, so a burst of fresh traffic does not push
        # out a request that is still likely to report.
        return min(candidates, key=lambda t: (t.first_seen_ms, t.trace_id))

    def _evict_locked(self, trace: TraceState, now: int) -> None:
        lost = trace.staged_count
        self._traces.pop(trace.trace_id, None)
        self._staged_spans -= lost
        if lost <= 0:
            return
        # A chain that was evicted once, re-reported, and is evicted again
        # must keep reporting every fragment it has lost.
        lost += trace.dropped_spans
        existing = self._evicted.get(trace.trace_id)
        if existing is not None:
            lost += existing.dropped_spans
        # Any report accepted in the future carries a request start no older
        # than `now - retention`; keeping the marker for `retention` past the
        # eviction therefore covers every report that could still join.
        self._evicted[trace.trace_id] = EvictedMarker(
            expires_at_ms=max(
                now + self._settings.retention_ms,
                existing.expires_at_ms if existing is not None else 0,
            ),
            dropped_spans=lost,
        )

    # -- sweeping ------------------------------------------------------------
    def sweep(self) -> dict:
        """Expire windows, retry failed writes, and prune eviction markers."""
        now = self._clock()
        with self._lock:
            for tid in [
                k for k, m in self._evicted.items() if m.expires_at_ms < now
            ]:
                del self._evicted[tid]
            retry_candidates = [
                t
                for t in self._traces.values()
                if t.write_failed
                and t.staged
                and not t.flushing
                and now >= t.next_retry_ms
                and now <= t.window_end(self._settings.retention_ms)
            ]
            expired = [
                t
                for t in self._traces.values()
                if now > t.window_end(self._settings.retention_ms)
                and not t.flushing
            ]

        retried = 0
        for trace in retry_candidates:
            if trace.staged and trace.write_failed:
                outcome = self._flush_trace(trace)
                if outcome is not None and outcome.get("written"):
                    retried += 1

        removed = 0
        for trace in expired:
            # One last attempt for an errored trace that still holds data.
            if trace.staged and trace.has_error and not trace.write_failed:
                self._flush_trace(trace)
            with self._lock:
                if trace.flushing:
                    continue
                if self._traces.get(trace.trace_id) is not trace:
                    continue
                if trace.staged:
                    # The window closed with unwritable data; it can no longer
                    # be retried, so release the staging.
                    self._staged_spans -= trace.staged_count
                    trace.staged = []
                self._traces.pop(trace.trace_id, None)
                removed += 1

        with self._lock:
            self._enforce_capacity_locked()
        return {"retried": retried, "expired": removed}

    # -- reads ---------------------------------------------------------------
    def stats(self) -> dict:
        with self._lock:
            return {
                "staged_traces": len(self._traces),
                "staged_spans": self._staged_spans,
                "max_staged_spans": self._settings.max_staged_spans,
                "eviction_markers": len(self._evicted),
                "retention_ms": self._settings.retention_ms,
                "last_error": self.last_error,
            }

    def staged_summary(self, trace_id: str) -> Optional[dict]:
        with self._lock:
            trace = self._traces.get(trace_id)
            if trace is None:
                return None
            return {
                "staged_spans": trace.staged_count,
                "has_error": trace.has_error,
                "archived": trace.archived,
                "dropped": trace.dropped,
                "write_failed": trace.write_failed,
            }
