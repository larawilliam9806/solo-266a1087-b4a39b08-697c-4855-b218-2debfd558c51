"""Attribution of gateway 5xx incidents to the failing downstream leaves.

Given a time window, every *gateway root span* (service ``gateway``, no
parent span id) that started inside the window and carries an error is a
starting point.  From each such root we walk **only erroring child
spans**, down to leaves that have no erroring child, and attribute the
trace to every leaf's ``(service, name)`` pair.  A trace contributes at
most once to any group, but may land in several groups when its error
tree branches.

The whole query runs through one :class:`~app.storage.SnapshotReader`, so
its answer is the archive as committed when the read started; segments
archived while the query runs are still written, they simply belong to
the next query.

Per-trace results are cached per set of starting roots and keyed by the
trace's ``span_count``: the sampler notifies us whenever a flush actually
inserts new segments, and even without that notification a stale entry is
detected from the signature and recomputed.  Re-queries over unchanged
traces therefore reuse the previous attribution, while a late report that
changes the shape of the error tree takes effect on the next query.
"""

from __future__ import annotations

import threading
import time
from collections import OrderedDict
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional, Set, Tuple

from .storage import ArchiveStore

# A terminal erroring span, identified by service and operation name.
GroupKey = Tuple[str, str]


def _now_ms() -> int:
    return int(time.time() * 1000)


@dataclass(frozen=True)
class TraceAttribution:
    """Attribution of one trace from one set of gateway roots.

    ``root_key`` records which gateway root spans the walk started from:
    a trace with several gateway roots can be selected with different
    root subsets by different windows, and each subset has its own entry.
    """

    trace_id: str
    root_key: Tuple[str, ...]
    groups: Tuple[GroupKey, ...]
    # Archive signature this result was computed from: the number of spans
    # stored for the trace.  It only ever grows, so a mismatch means new
    # segments were archived and the result must be rebuilt.
    span_count: int


class Attributor:
    def __init__(
        self,
        store: ArchiveStore,
        *,
        cache_size: int = 10_000,
        clock: Callable[[], int] = _now_ms,
    ) -> None:
        self._store = store
        self._cache_size = cache_size
        self._clock = clock
        # Bounded LRU so a long-running process cannot grow the cache
        # without limit as new traces accumulate.  Keys carry the root
        # set because one trace may be walked from different roots in
        # different windows.
        self._cache: "OrderedDict[Tuple[str, Tuple[str, ...]], TraceAttribution]" = (
            OrderedDict()
        )
        # Reverse index so invalidating one trace drops every root subset.
        self._trace_keys: Dict[str, Set[Tuple[str, ...]]] = {}
        self._lock = threading.Lock()
        self._hits = 0
        self._misses = 0

    # -- cache hooks ---------------------------------------------------------
    def trace_archived(self, trace_id: str, inserted: int) -> None:
        """Sampler hook: called after a flush commits ``inserted`` spans."""
        if inserted > 0:
            self.invalidate(trace_id)

    def invalidate(self, trace_id: str) -> None:
        """Drop every cached attribution of one trace (new segments archived).

        The span-count signature would also reject the stale entries on
        the next read; this hook just makes invalidation immediate and
        keeps the cache from holding dead entries until their eviction.
        """
        with self._lock:
            for root_key in self._trace_keys.pop(trace_id, set()):
                self._cache.pop((trace_id, root_key), None)

    def cache_stats(self) -> dict:
        with self._lock:
            return {
                "entries": len(self._cache),
                "max_entries": self._cache_size,
                "hits": self._hits,
                "misses": self._misses,
            }

    # -- query ---------------------------------------------------------------
    def attribute_window(
        self, start_ms: int, end_ms: int
    ) -> dict:
        """Attribute all gateway 5xx roots that started in the window."""
        now_ms = self._clock()
        with self._store.snapshot() as reader:
            # Pinned to whatever is committed at this first read.  Old
            # archives are rows like any other and are included.
            roots_by_trace = reader.error_gateway_roots(start_ms, end_ms)
            signatures = reader.trace_span_counts(roots_by_trace.keys())

            # Group key -> set of trace ids; sets give the "count a trace
            # at most once per group" guarantee even with multiple roots
            # or branching error trees.
            groups: Dict[GroupKey, Set[str]] = {}
            traces_considered = 0
            for trace_id, root_ids in roots_by_trace.items():
                traces_considered += 1
                attribution = self._attribution_for(
                    reader,
                    trace_id,
                    tuple(sorted(root_ids)),
                    signatures.get(trace_id),
                )
                for key in attribution.groups:
                    groups.setdefault(key, set()).add(trace_id)

        result_groups = [
            {
                "service": service,
                "operation": name,
                "trace_count": len(trace_ids),
                "sample_trace_id": min(trace_ids),
            }
            for (service, name), trace_ids in sorted(
                groups.items(),
                key=lambda item: (-len(item[1]), item[0][0], item[0][1]),
            )
        ]
        return {
            "start_ms": start_ms,
            "end_ms": end_ms,
            "generated_at_ms": now_ms,
            "trace_count": traces_considered,
            "group_count": len(result_groups),
            "groups": result_groups,
        }

    # -- per-trace walk ------------------------------------------------------
    def _attribution_for(
        self,
        reader,
        trace_id: str,
        root_key: Tuple[str, ...],
        span_count: Optional[int],
    ) -> TraceAttribution:
        cached = self._cached_if_fresh(trace_id, root_key, span_count)
        if cached is not None:
            return cached

        spans = reader.spans_by_trace(trace_id)
        by_id = {s["span_id"]: s for s in spans}
        children: Dict[str, List[dict]] = {}
        for span in spans:
            parent = span["parent_span_id"]
            if parent is not None:
                children.setdefault(parent, []).append(span)

        # Only erroring spans are ever enqueued, so every edge the walk
        # crosses is an erroring parent -> erroring child edge.
        visited: Set[str] = set()
        frontier = [
            by_id[rid]
            for rid in root_key
            if rid in by_id and by_id[rid]["error"]
        ]
        leaf_keys: Set[GroupKey] = set()
        while frontier:
            span = frontier.pop()
            if span["span_id"] in visited:
                continue
            visited.add(span["span_id"])
            error_children = [
                child
                for child in children.get(span["span_id"], ())
                if child["error"]
            ]
            if not error_children:
                # Terminal node of the error walk: the service and
                # operation an on-call should inspect first.
                leaf_keys.add((span["service"], span["name"]))
                continue
            frontier.extend(error_children)

        attribution = TraceAttribution(
            trace_id=trace_id,
            root_key=root_key,
            groups=tuple(sorted(leaf_keys)),
            span_count=span_count if span_count is not None else len(spans),
        )
        self._store_computed(trace_id, root_key, attribution)
        return attribution

    # -- cache internals -----------------------------------------------------
    def _cached_if_fresh(
        self,
        trace_id: str,
        root_key: Tuple[str, ...],
        span_count: Optional[int],
    ) -> Optional[TraceAttribution]:
        key = (trace_id, root_key)
        with self._lock:
            cached = self._cache.get(key)
            # A missing signature simply forces a recompute.
            if cached is not None and (
                span_count is None or cached.span_count == span_count
            ):
                self._hits += 1
                self._cache.move_to_end(key)
                return cached
            if cached is not None:
                self._cache.pop(key, None)
                self._trace_keys.get(trace_id, set()).discard(root_key)
            self._misses += 1
        return None

    def _store_computed(
        self,
        trace_id: str,
        root_key: Tuple[str, ...],
        attribution: TraceAttribution,
    ) -> None:
        key = (trace_id, root_key)
        with self._lock:
            if key not in self._cache:
                self._trace_keys.setdefault(trace_id, set()).add(root_key)
            self._cache[key] = attribution
            self._cache.move_to_end(key)
            while len(self._cache) > self._cache_size:
                evicted_key, _ = self._cache.popitem(last=False)
                evicted_trace, evicted_root = evicted_key
                roots = self._trace_keys.get(evicted_trace)
                if roots is not None:
                    roots.discard(evicted_root)
                    if not roots:
                        self._trace_keys.pop(evicted_trace, None)
