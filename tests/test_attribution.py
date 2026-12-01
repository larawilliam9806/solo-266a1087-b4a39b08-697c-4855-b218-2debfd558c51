"""Attribution behaviour: windowed gateway-5xx root walks and caching."""

from __future__ import annotations

import threading

from app.attribution import Attributor
from app.models import SpanIn


def span(trace_id, span_id, start, *, parent=None, error=False,
         service="gateway", name="", status_code=None):
    return SpanIn(
        trace_id=trace_id,
        span_id=span_id,
        parent_span_id=parent,
        service=service,
        name=name,
        request_start_ms=start,
        error=error,
        status_code=status_code,
    )


def make_attributor(store):
    return Attributor(store)


def group_map(result):
    return {(g["service"], g["operation"]): g for g in result["groups"]}


# -- basic walk -------------------------------------------------------------
def test_attributes_5xx_root_to_erroring_leaf(sampler, store, clock):
    start = clock.now - 1_000
    sampler.ingest(
        span("t1", "gw", start, error=True, name="GET /", status_code=502)
    )
    sampler.ingest(
        span("t1", "p", start + 1, parent="gw", error=True,
             service="payment", name="charge")
    )
    attributor = make_attributor(store)
    result = attributor.attribute_window(start - 10, start + 10)

    assert result["trace_count"] == 1
    assert result["group_count"] == 1
    group = result["groups"][0]
    assert group["service"] == "payment"
    assert group["operation"] == "charge"
    assert group["trace_count"] == 1
    assert group["sample_trace_id"] == "t1"


def test_walk_never_crosses_non_error_edge(sampler, store, clock):
    # gw(5xx) -> ok child -> erroring grandchild: the grandchild is behind
    # a healthy edge and must NOT be blamed.
    start = clock.now - 1_000
    sampler.ingest(span("t", "gw", start, error=True))
    sampler.ingest(
        span("t", "ok", start + 1, parent="gw", service="billing",
             name="lookup")
    )
    sampler.ingest(
        span("t", "boom", start + 2, parent="ok", error=True,
             service="billing", name="crash")
    )
    result = make_attributor(store).attribute_window(start - 10, start + 10)

    # The walk stops at the gateway root itself: it has no erroring child.
    assert result["group_count"] == 1
    assert result["groups"][0]["service"] == "gateway"


def test_branches_attribute_to_every_erroring_leaf(sampler, store, clock):
    start = clock.now - 1_000
    sampler.ingest(span("t", "gw", start, error=True, name="GET /"))
    sampler.ingest(
        span("t", "a", start + 1, parent="gw", error=True,
             service="svc-a", name="op-a")
    )
    sampler.ingest(
        span("t", "b", start + 2, parent="gw", error=True,
             service="svc-b", name="op-b")
    )
    result = make_attributor(store).attribute_window(start - 10, start + 10)
    keys = {(g["service"], g["operation"]) for g in result["groups"]}
    assert keys == {("svc-a", "op-a"), ("svc-b", "op-b")}
    assert all(g["trace_count"] == 1 for g in result["groups"])


def test_same_leaf_operation_groups_traces(sampler, store, clock):
    start = clock.now - 1_000
    for tid in ("t1", "t2", "t3"):
        sampler.ingest(span(tid, "gw", start, error=True))
        sampler.ingest(
            span(tid, "down", start + 1, parent="gw", error=True,
                 service="payment", name="charge")
        )
    result = make_attributor(store).attribute_window(start - 10, start + 10)
    assert result["group_count"] == 1
    group = result["groups"][0]
    assert group["trace_count"] == 3


def test_trace_counts_once_per_group_even_with_two_roots(sampler, store, clock):
    # Two gateway error roots in one trace both reach the same leaf pair.
    start = clock.now - 1_000
    sampler.ingest(span("t", "gw1", start, error=True))
    sampler.ingest(span("t", "gw2", start + 5, error=True))
    sampler.ingest(
        span("t", "leaf", start + 1, parent="gw1", error=True,
             service="payment", name="charge")
    )
    sampler.ingest(
        span("t", "leaf2", start + 6, parent="gw2", error=True,
             service="payment", name="charge")
    )
    result = make_attributor(store).attribute_window(start - 10, start + 10)
    assert result["group_count"] == 1
    assert result["groups"][0]["trace_count"] == 1
    assert result["trace_count"] == 1


def test_gateway_root_without_erroring_children_is_its_own_leaf(
    sampler, store, clock
):
    start = clock.now - 1_000
    sampler.ingest(span("t", "gw", start, error=True, name="entry"))
    sampler.ingest(
        span("t", "ok", start + 1, parent="gw", service="auth", name="check")
    )
    result = make_attributor(store).attribute_window(start - 10, start + 10)
    assert group_map(result) == {
        ("gateway", "entry"): {
            "service": "gateway",
            "operation": "entry",
            "trace_count": 1,
            "sample_trace_id": "t",
        }
    }


# -- window selection -------------------------------------------------------
def test_only_roots_starting_in_window_are_considered(sampler, store, clock):
    base = clock.now - 60_000
    sampler.ingest(span("old", "gw", base, error=True))
    sampler.ingest(
        span("old", "leaf", base + 1, parent="gw", error=True,
             service="payment", name="charge")
    )
    fresh = clock.now - 1_000
    sampler.ingest(span("new", "gw", fresh, error=True))
    sampler.ingest(
        span("new", "leaf", fresh + 1, parent="gw", error=True,
             service="billing", name="invoice")
    )
    result = make_attributor(store).attribute_window(fresh - 10, fresh + 10)
    assert result["trace_count"] == 1
    assert result["groups"][0]["service"] == "billing"


def test_window_bounds_are_inclusive(sampler, store, clock):
    start = clock.now - 10_000
    sampler.ingest(span("edge", "gw", start, error=True))
    attributor = make_attributor(store)
    inside = attributor.attribute_window(start, start)
    assert inside["trace_count"] == 1
    before = attributor.attribute_window(start + 1, start + 10)
    assert before["trace_count"] == 0


def test_non_gateway_roots_and_successful_gateway_roots_ignored(
    sampler, store, clock
):
    start = clock.now - 1_000
    # Erroring span without a parent but not from the gateway.
    sampler.ingest(
        span("t1", "root", start, error=True, service="worker", name="job")
    )
    # Gateway root without an error (no 5xx).
    sampler.ingest(span("t2", "gw", start, service="gateway", name="ok"))
    result = make_attributor(store).attribute_window(start - 10, start + 10)
    assert result["trace_count"] == 0
    assert result["groups"] == []


def test_status_code_5xx_marks_root_as_error(sampler, store, clock):
    start = clock.now - 1_000
    sampler.ingest(span("t", "gw", start, status_code=503))
    result = make_attributor(store).attribute_window(start - 10, start + 10)
    assert result["trace_count"] == 1


def test_sample_trace_id_is_revisitable_and_stable(sampler, store, clock):
    start = clock.now - 1_000
    for tid in ("aaa", "bbb", "ccc"):
        sampler.ingest(span(tid, "gw", start, error=True))
        sampler.ingest(
            span(tid, "leaf", start + 1, parent="gw", error=True,
                 service="payment", name="charge")
        )
    attributor = make_attributor(store)
    first = attributor.attribute_window(start - 10, start + 10)
    second = attributor.attribute_window(start - 10, start + 10)
    assert first["groups"][0]["sample_trace_id"] == "aaa"
    assert second["groups"][0]["sample_trace_id"] == "aaa"
    # The sample id must resolve through the existing trace lookup.
    assert store.get_trace("aaa") is not None


def test_groups_sorted_by_trace_count_then_service_and_operation(
    sampler, store, clock
):
    start = clock.now - 1_000
    # Two traces hitting payment.charge, one hitting auth.deny.
    for tid in ("t1", "t2"):
        sampler.ingest(span(tid, "gw", start, error=True))
        sampler.ingest(
            span(tid, "leaf", start + 1, parent="gw", error=True,
                 service="payment", name="charge")
        )
    sampler.ingest(span("t3", "gw", start, error=True))
    sampler.ingest(
        span("t3", "leaf", start + 1, parent="gw", error=True,
             service="auth", name="deny")
    )
    result = make_attributor(store).attribute_window(start - 10, start + 10)
    ordered = [(g["service"], g["operation"], g["trace_count"])
               for g in result["groups"]]
    assert ordered == [
        ("payment", "charge", 2),
        ("auth", "deny", 1),
    ]


# -- caching ----------------------------------------------------------------
def test_unchanged_trace_reuses_cached_attribution(sampler, store, clock):
    start = clock.now - 1_000
    sampler.ingest(span("t", "gw", start, error=True))
    sampler.ingest(
        span("t", "leaf", start + 1, parent="gw", error=True,
             service="payment", name="charge")
    )
    attributor = make_attributor(store)
    attributor.attribute_window(start - 10, start + 10)
    stats = attributor.cache_stats()
    assert stats["misses"] == 1 and stats["hits"] == 0

    # Re-querying the same window must serve the trace from cache.
    attributor.attribute_window(start - 10, start + 10)
    stats = attributor.cache_stats()
    assert stats["hits"] == 1 and stats["misses"] == 1


def test_late_report_invalidates_cache_and_next_query_uses_new_attribution(
    sampler, store, clock
):
    start = clock.now - 1_000
    sampler.ingest(span("t", "gw", start, error=True))
    attributor = make_attributor(store)
    first = attributor.attribute_window(start - 10, start + 10)
    assert first["groups"][0]["service"] == "gateway"

    # A late report extends the error tree; the sampler must invalidate.
    sampler.ingest(
        span("t", "leaf", start + 2, parent="gw", error=True,
             service="payment", name="charge")
    )
    second = attributor.attribute_window(start - 10, start + 10)
    keys = {(g["service"], g["operation"]) for g in second["groups"]}
    assert keys == {("payment", "charge")}
    assert attributor.cache_stats()["misses"] == 2


def test_duplicate_report_keeps_cached_attribution(sampler, store, clock):
    start = clock.now - 1_000
    gw = span("t", "gw", start, error=True)
    sampler.ingest(gw)
    attributor = make_attributor(store)
    attributor.attribute_window(start - 10, start + 10)
    # Re-reporting the identical span inserts nothing: cache stays valid.
    sampler.ingest(
        SpanIn(
            trace_id="t", span_id="gw", request_start_ms=start,
            service="gateway", error=True,
        )
    )
    attributor.attribute_window(start - 10, start + 10)
    assert attributor.cache_stats()["hits"] == 1


def test_stale_signature_forces_recompute(sampler, store, clock):
    start = clock.now - 1_000
    sampler.ingest(span("t", "gw", start, error=True))
    attributor = make_attributor(store)
    attributor.attribute_window(start - 10, start + 10)
    # Simulate a lost invalidation: the span_count signature still
    # catches the change and rebuilds the result.
    key = ("t", ("gw",))
    cached = attributor._cache[key]
    attributor._cache[key] = type(cached)(
        trace_id=cached.trace_id,
        root_key=cached.root_key,
        groups=cached.groups,
        span_count=cached.span_count - 1,
    )
    sampler.ingest(
        span("t", "leaf", start + 2, parent="gw", error=True,
             service="payment", name="charge")
    )
    result = attributor.attribute_window(start - 10, start + 10)
    assert result["groups"][0]["service"] == "payment"
    assert attributor.cache_stats()["misses"] == 2


def test_cache_is_per_root_subset_for_multi_root_trace(sampler, store, clock):
    # One trace with two gateway roots starting at different times; each
    # window selects a different root subset and must get its own result,
    # never a stale answer cached for the other subset.
    start = clock.now - 1_000
    sampler.ingest(span("t", "gw1", start, error=True, name="r1"))
    sampler.ingest(
        span("t", "leaf1", start + 1, parent="gw1", error=True,
             service="payment", name="charge")
    )
    sampler.ingest(span("t", "gw2", start + 100, error=True, name="r2"))
    sampler.ingest(
        span("t", "leaf2", start + 101, parent="gw2", error=True,
             service="auth", name="deny")
    )
    attributor = make_attributor(store)

    # Narrow window selects only gw1.
    only_r1 = attributor.attribute_window(start - 10, start + 50)
    keys_r1 = {(g["service"], g["operation"]) for g in only_r1["groups"]}
    assert keys_r1 == {("payment", "charge")}

    # Wider window selects both roots; must not reuse the gw1-only cache.
    both = attributor.attribute_window(start - 10, start + 200)
    keys_both = {(g["service"], g["operation"]) for g in both["groups"]}
    assert keys_both == {("payment", "charge"), ("auth", "deny")}

    # Re-querying the narrow window still returns the gw1-only result.
    again_r1 = attributor.attribute_window(start - 10, start + 50)
    keys_again = {(g["service"], g["operation"])
                  for g in again_r1["groups"]}
    assert keys_again == {("payment", "charge")}
    # Two distinct cache entries coexist for the same trace.
    assert attributor.cache_stats()["entries"] == 2


# -- snapshot semantics -----------------------------------------------------
def test_query_pinned_to_commit_at_read_start(sampler, store, monkeypatch, clock):
    start = clock.now - 1_000
    sampler.ingest(span("t", "gw", start, error=True))
    attributor = make_attributor(store)

    entered = threading.Event()
    release = threading.Event()
    original = type(store).snapshot

    class BlockingSnapshot:
        def __init__(self, inner):
            self._inner = inner
            self._reader = inner.__enter__()

        def __enter__(self):
            # The snapshot is already pinned by the context manager's
            # initial read; block query logic while writers run.
            entered.set()
            assert release.wait(timeout=5)
            return self._reader

        def __exit__(self, *exc):
            return self._inner.__exit__(*exc)

    def blocking_snapshot(self):
        return BlockingSnapshot(original(self))

    monkeypatch.setattr(type(store), "snapshot", blocking_snapshot)
    holder = {}

    def run_query():
        holder["result"] = attributor.attribute_window(start - 10, start + 10)

    worker = threading.Thread(target=run_query)
    worker.start()
    assert entered.wait(timeout=5)

    # The query's snapshot is open; a new error trace archives meanwhile
    # and must keep ingesting normally, but must not appear in the answer.
    other_start = clock.now - 500
    sampler.ingest(span("other", "gw", other_start, error=True))
    sampler.ingest(
        span("other", "leaf", other_start + 1, parent="gw", error=True,
             service="payment", name="charge")
    )
    release.set()
    worker.join(timeout=5)

    assert holder["result"]["trace_count"] == 1
    assert holder["result"]["groups"][0]["service"] == "gateway"
    # The next query starts a fresh snapshot and sees the new archive.
    later = attributor.attribute_window(start - 10, other_start + 10)
    assert later["trace_count"] == 2


def test_pre_existing_archive_rows_are_included(settings, store, clock):
    # A sampler that has already exited leaves committed rows behind; a
    # fresh attributor over the same DB file must attribute them.
    from app.sampler import TailSampler

    start = clock.now - 1_000
    old_sampler = TailSampler(store, settings, clock=clock)
    old_sampler.ingest(span("legacy", "gw", start, error=True))
    old_sampler.ingest(
        span("legacy", "leaf", start + 1, parent="gw", error=True,
             service="payment", name="charge")
    )
    result = Attributor(store).attribute_window(start - 10, start + 10)
    assert result["trace_count"] == 1
    assert result["groups"][0]["sample_trace_id"] == "legacy"


def test_cache_is_bounded(sampler, store, clock):
    start = clock.now - 1_000
    attributor = Attributor(store, cache_size=2)
    for i in range(5):
        sampler.ingest(span(f"t{i}", "gw", start + i, error=True))
    attributor.attribute_window(start - 10, start + 10)
    assert attributor.cache_stats()["entries"] == 2
