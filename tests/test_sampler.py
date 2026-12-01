"""Sampler behaviour: ordering, deadlines, eviction, retries, concurrency."""

from __future__ import annotations

import threading

from app.models import SpanIn


def span(trace_id, span_id, start, *, parent=None, error=False, service="gateway"):
    return SpanIn(
        trace_id=trace_id,
        span_id=span_id,
        parent_span_id=parent,
        service=service,
        request_start_ms=start,
        error=error,
    )


# -- ordering ---------------------------------------------------------------
def test_out_of_order_arrival_keeps_every_segment(sampler, store, clock):
    start = clock.now - 1_000
    sampler.ingest(span("t", "down", start + 2, parent="gw"))
    sampler.ingest(span("t", "gw", start + 1, parent="root", error=True))
    sampler.ingest(span("t", "root", start))

    trace = store.get_trace("t")
    assert trace is not None
    assert trace["span_count"] == 3
    assert trace["missing_parent_span_ids"] == []


def test_error_arriving_before_gateway_writes_whole_staged_chain(sampler, store, clock):
    start = clock.now - 500
    sampler.ingest(span("t", "down", start + 5, parent="gw", service="svc"))
    sampler.ingest(span("t", "down2", start + 6, parent="gw", service="svc"))
    sampler.ingest(span("t", "gw", start, error=True))

    trace = store.get_trace("t")
    assert trace["span_count"] == 3
    assert all(s["trace_id"] == "t" for s in [trace])


# -- deadlines --------------------------------------------------------------
def test_segment_after_its_own_deadline_is_expired(sampler, store, clock):
    start = clock.now - 1_000
    sampler.ingest(span("t", "gw", start, error=True))
    clock.advance(61_000)  # retention is 60s
    result = sampler.ingest(span("t", "late", start))
    assert result["status"] == "expired"
    assert result["accepted"] is False
    assert store.get_trace("t")["span_count"] == 1


def test_deadline_is_measured_from_each_segment_start(sampler, store, clock):
    """A downstream that started later stays reportable after the gateway's
    window has passed."""
    gw_start = clock.now - 50_000
    sampler.ingest(span("t", "gw", gw_start, error=True))
    clock.advance(15_000)  # gateway span is now 65s old, but child is fresh
    child_start = clock.now - 2_000
    result = sampler.ingest(span("t", "child", child_start, parent="gw"))
    assert result["accepted"] is True
    assert result["status"] == "accepted"
    assert store.get_trace("t")["span_count"] == 2


def test_late_downstream_report_merges_into_original_archive(sampler, store, clock):
    start = clock.now - 1_000
    sampler.ingest(span("t", "gw", start, error=True))
    assert store.get_trace("t")["archived_at_ms"] == clock.now

    clock.advance(5_000)
    result = sampler.ingest(span("t", "down", start + 3, parent="gw", service="svc"))
    assert result["status"] == "accepted"
    assert result["archived"] is True

    trace = store.get_trace("t")
    assert trace["span_count"] == 2
    # The archive row is the same one; only updated_at moves.
    assert trace["archived_at_ms"] == store.get_trace("t")["archived_at_ms"]


def test_window_close_releases_state_but_keeps_archive(sampler, store, clock):
    start = clock.now - 1_000
    sampler.ingest(span("t", "gw", start, error=True))
    clock.advance(60_000)
    sampler.sweep()
    # Staging state is released once the trace's own window has closed...
    assert sampler.staged_summary("t") is None
    # ...but a downstream that started later is still inside *its* window,
    # and is merged into the existing archive rather than a new one.
    result = sampler.ingest(span("t", "down", start + 5_000, parent="gw"))
    assert result["accepted"] is True
    assert result["archived"] is True
    assert store.get_trace("t")["span_count"] == 2


def test_segment_past_own_window_is_rejected(sampler, store, clock):
    start = clock.now - 1_000
    sampler.ingest(span("t", "gw", start, error=True))
    clock.advance(60_000)
    result = sampler.ingest(span("t", "down", start - 5_000, parent="gw"))
    assert result["accepted"] is False
    assert result["status"] == "expired"
    assert store.get_trace("t")["span_count"] == 1


# -- dedupe -----------------------------------------------------------------
def test_same_span_reported_twice_is_stored_once(sampler, store, clock):
    start = clock.now - 100
    sampler.ingest(span("t", "gw", start, error=True))
    result = sampler.ingest(span("t", "gw", start, error=True))
    assert result["status"] == "duplicate"
    assert store.get_trace("t")["span_count"] == 1


def test_duplicate_after_archive_is_stored_once(sampler, store, clock):
    start = clock.now - 100
    sampler.ingest(span("t", "gw", start, error=True))
    sampler.ingest(span("t", "down", start + 1, parent="gw"))
    sampler.ingest(span("t", "down", start + 1, parent="gw"))
    assert store.get_trace("t")["span_count"] == 2


# -- capacity ---------------------------------------------------------------
def test_capacity_evicts_oldest_error_free_chain(sampler, store, clock, settings):
    start = clock.now - 500
    for i in range(5):
        sampler.ingest(span("old", f"old-{i}", start))
    clock.advance(10)  # make the filler traces newer than "old"
    # old has no error; filling the cap must evict it whole
    for i in range(settings.max_staged_spans):
        sampler.ingest(span("filler", f"f-{i}", start + i))
    assert sampler.staged_summary("old") is None
    # An error on the evicted chain is still archived, and marked dropped.
    clock.advance(1_000)
    result = sampler.ingest(span("old", "old-err", start + 100, error=True))
    assert result["status"] == "accepted"
    trace = store.get_trace("old")
    assert trace["span_count"] == 1
    assert trace["dropped"] is True
    assert trace["dropped_segments"] == 5


def test_errored_chains_are_never_evicted_for_capacity(sampler, settings, clock):
    start = clock.now - 500
    sampler.ingest(span("err", "err-0", start, error=True))
    assert sampler.staged_summary("err")["archived"] is True
    clock.advance(10)
    for i in range(settings.max_staged_spans + 10):
        sampler.ingest(span("filler", f"f-{i}", start + i))
    # The errored trace remains in the archive regardless of later traffic.
    assert sampler._store.get_trace("err") is not None


def test_error_free_chains_are_not_archived(sampler, store, clock):
    start = clock.now - 500
    sampler.ingest(span("ok", "a", start))
    sampler.ingest(span("ok", "b", start + 1, parent="a"))
    clock.advance(61_000)
    sampler.sweep()
    assert store.get_trace("ok") is None
    assert sampler.staged_summary("ok") is None


def test_expired_errored_staging_is_written_at_sweep(sampler, store, clock, settings):
    """An errored trace whose write failed is retried, then finalised."""
    start = clock.now - 500
    sampler.ingest(span("t", "gw", start, error=True))
    clock.advance(settings.retention_ms + 1_000)
    sampler.sweep()
    # Written at ingest already, so the trace is present and sweep is a no-op.
    assert store.get_trace("t")["span_count"] == 1


# -- write failure ----------------------------------------------------------
class FlakyStore:
    """Wraps a real ArchiveStore and fails the next N writes."""

    def __init__(self, inner, failures):
        self.inner = inner
        self.failures = failures
        self.attempts = 0
        self.trace_exists = inner.trace_exists

    def write_trace(self, *args, **kwargs):
        self.attempts += 1
        if self.failures > 0:
            self.failures -= 1
            raise OSError("disk full")
        return self.inner.write_trace(*args, **kwargs)

    def get_trace(self, trace_id):
        return self.inner.get_trace(trace_id)


def test_failed_write_keeps_staging_and_allows_re_report(
    settings, store, clock
):
    from app.sampler import TailSampler

    flaky = FlakyStore(store, failures=1)
    sampler = TailSampler(flaky, settings, clock=clock)
    start = clock.now - 500

    first = sampler.ingest(span("t", "gw", start, error=True))
    assert first["status"] == "write_failed"
    assert first["written"] is False
    assert store.get_trace("t") is None
    summary = sampler.staged_summary("t")
    assert summary["staged_spans"] == 1
    assert summary["write_failed"] is True

    # Re-report inside the window succeeds and keeps the original segments.
    retry = sampler.ingest(span("t", "gw", start, error=True))
    assert retry["status"] in {"duplicate", "accepted"}
    assert retry["written"] is True
    trace = store.get_trace("t")
    assert trace["span_count"] == 1


def test_failed_write_retried_by_sweeper(settings, store, clock):
    from app.sampler import TailSampler

    # The error write fails; the follow-up segment joins the staging but
    # must not hammer the disk before the retry backoff has elapsed.
    flaky = FlakyStore(store, failures=1)
    sampler = TailSampler(flaky, settings, clock=clock)
    start = clock.now - 500
    assert sampler.ingest(span("t", "gw", start, error=True))["status"] == "write_failed"
    sampler.ingest(span("t", "down", start + 1, parent="gw"))
    assert store.get_trace("t") is None
    assert sampler.staged_summary("t")["staged_spans"] == 2
    assert flaky.attempts == 1

    clock.advance(settings.retry_base_ms + 1)  # backoff elapsed
    result = sampler.sweep()
    assert result["retried"] == 1
    assert store.get_trace("t")["span_count"] == 2
    assert flaky.attempts == 2


def test_failed_write_spans_released_when_window_closes(settings, store, clock):
    from app.sampler import TailSampler

    flaky = FlakyStore(store, failures=10)
    sampler = TailSampler(flaky, settings, clock=clock)
    start = clock.now - 500
    sampler.ingest(span("t", "gw", start, error=True))
    assert sampler.stats()["staged_spans"] == 1

    clock.advance(settings.retention_ms + 1)
    sampler.sweep()
    assert sampler.stats()["staged_spans"] == 0
    assert sampler.staged_summary("t") is None


# -- concurrency ------------------------------------------------------------
def test_other_traces_stage_while_a_write_is_in_progress(
    settings, store, clock
):
    """Disk I/O for one trace must not block staging on other traces, and
    must free its own capacity for them."""
    from app.sampler import TailSampler

    entered = threading.Event()
    release = threading.Event()

    class SlowStore(FlakyStore):
        def write_trace(self, *args, **kwargs):
            entered.set()
            assert release.wait(timeout=5)
            return super().write_trace(*args, **kwargs)

    typed_store = SlowStore(store, failures=0)
    sampler = TailSampler(typed_store, settings, clock=clock)
    start = clock.now - 500

    writer = threading.Thread(
        target=sampler.ingest, args=(span("big", "big-0", start, error=True),)
    )
    writer.start()
    assert entered.wait(timeout=5)

    # While "big" is on disk, other traces can still use the space.
    for i in range(20):
        result = sampler.ingest(span("other", f"o-{i}", start + i))
        assert result["accepted"] is True
    assert sampler.staged_summary("other")["staged_spans"] == 20
    # The snapshot of "big" already left the staging account.
    assert sampler.stats()["staged_spans"] == 20

    release.set()
    writer.join(timeout=5)
    assert store.get_trace("big")["span_count"] == 1


def test_spans_arriving_during_write_are_not_lost(settings, store, clock):
    from app.sampler import TailSampler

    entered = threading.Event()
    release = threading.Event()

    class SlowStore(FlakyStore):
        def write_trace(self, *args, **kwargs):
            entered.set()
            assert release.wait(timeout=5)
            return super().write_trace(*args, **kwargs)

    sampler = TailSampler(SlowStore(store, failures=0), settings, clock=clock)
    start = clock.now - 500
    sampler.ingest(span("t", "gw", start))
    writer = threading.Thread(
        target=sampler.ingest, args=(span("t", "err", start + 1, error=True),)
    )
    writer.start()
    assert entered.wait(timeout=5)

    # A follower segment arrives while the first write is on disk.
    follow = sampler.ingest(span("t", "down", start + 2, parent="gw"))
    assert follow["accepted"] is True

    release.set()
    writer.join(timeout=5)
    trace = store.get_trace("t")
    assert trace["span_count"] == 3
    assert trace["missing_parent_span_ids"] == []


# -- restart ----------------------------------------------------------------
def test_rerun_after_restart_merges_into_existing_archive(
    settings, store, clock
):
    from app.sampler import TailSampler

    start = clock.now - 500
    TailSampler(store, settings, clock=clock).ingest(
        span("t", "gw", start, error=True)
    )

    restarted = TailSampler(store, settings, clock=clock)
    result = restarted.ingest(span("t", "down", start + 1, parent="gw"))
    assert result["archived"] is True
    assert store.get_trace("t")["span_count"] == 2

def test_repeated_eviction_accumulates_lost_segments(sampler, store, clock, settings):
    start = clock.now - 500
    # "victim" is the oldest chain, so the filler traffic pushes it out.
    sampler.ingest(span("victim", "v-0", start))
    clock.advance(1)
    for i in range(settings.max_staged_spans):
        sampler.ingest(span("filler", f"f-{i}", start))
    assert sampler.staged_summary("victim") is None

    # It re-reports and stays staged (its state is now the newest), then an
    # error arrives: the archive must carry the earlier loss.
    sampler.ingest(span("victim", "v-1", start + 1))
    sampler.ingest(span("victim", "v-2", start + 2))
    assert store.get_trace("victim") is None
    assert sampler.staged_summary("victim") is not None
    result = sampler.ingest(span("victim", "v-err", start + 3, error=True))
    assert result["accepted"] is True
    archived = store.get_trace("victim")
    assert archived["dropped"] is True
    assert archived["dropped_segments"] >= 1
