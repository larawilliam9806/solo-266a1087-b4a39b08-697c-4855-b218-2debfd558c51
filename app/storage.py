"""SQLite archive of closed error traces.

Only traces that saw an error reach this layer.  A trace and its segments are
written in a single transaction and ``(trace_id, span_id)`` is a primary key,
so re-reporting a segment can never store it twice.

Write failures are surfaced to the caller; the sampler keeps its staging and
lets the reporter retry inside the reporting window.
"""

from __future__ import annotations

import contextlib
import json
import os
import sqlite3
import threading
from typing import Dict, Iterable, List, Optional, Sequence

from .models import SpanIn

SCHEMA = """
CREATE TABLE IF NOT EXISTS traces (
    trace_id         TEXT PRIMARY KEY,
    request_start_ms INTEGER NOT NULL,
    archived_at_ms   INTEGER NOT NULL,
    updated_at_ms    INTEGER NOT NULL,
    dropped_segments INTEGER NOT NULL DEFAULT 0,
    span_count       INTEGER NOT NULL DEFAULT 0,
    error_spans      INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS spans (
    trace_id         TEXT NOT NULL,
    span_id          TEXT NOT NULL,
    parent_span_id   TEXT,
    service          TEXT NOT NULL,
    name             TEXT NOT NULL,
    request_start_ms INTEGER NOT NULL,
    duration_ms      INTEGER NOT NULL,
    error            INTEGER NOT NULL,
    status_code      INTEGER,
    attributes       TEXT NOT NULL,
    archived_at_ms   INTEGER NOT NULL,
    PRIMARY KEY (trace_id, span_id),
    FOREIGN KEY (trace_id) REFERENCES traces(trace_id)
);

CREATE INDEX IF NOT EXISTS idx_spans_parent
    ON spans (trace_id, parent_span_id);

-- Gateway root spans are the entry point of attribution queries; the partial
-- index keeps the time-window lookup small even on long-lived archives.
CREATE INDEX IF NOT EXISTS idx_spans_gateway_roots
    ON spans (request_start_ms, trace_id, span_id)
    WHERE parent_span_id IS NULL AND service = 'gateway';
"""


class ArchiveStore:
    """Thread-safe SQLite writer; one connection per thread."""

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        directory = os.path.dirname(os.path.abspath(db_path))
        os.makedirs(directory, exist_ok=True)
        self._local = threading.local()
        self._connections: List[sqlite3.Connection] = []
        self._connections_lock = threading.Lock()
        self._ensure_schema()

    # -- connections ---------------------------------------------------------
    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30.0, isolation_level=None)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA busy_timeout=30000")
        conn.execute("PRAGMA foreign_keys=ON")
        with self._connections_lock:
            self._connections.append(conn)
        return conn

    def _conn(self) -> sqlite3.Connection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = self._connect()
            self._local.conn = conn
        return conn

    def _ensure_schema(self) -> None:
        conn = self._connect()
        try:
            conn.executescript(SCHEMA)
        finally:
            conn.close()

    def close(self) -> None:
        conn = getattr(self._local, "conn", None)
        if conn is not None:
            conn.close()
            self._local.conn = None
        with self._connections_lock:
            remaining = [c for c in self._connections if c is not conn]
            self._connections = remaining

    # -- writes --------------------------------------------------------------
    def write_trace(
        self,
        trace_id: str,
        spans: Sequence[SpanIn],
        *,
        dropped_spans: int,
        error_spans: int,
        archived_at_ms: int,
    ) -> int:
        """Atomically persist a trace and its new spans.

        ``spans`` may contain segments that are already archived; they are
        ignored.  Returns the number of spans newly inserted.  Any failure
        rolls the whole transaction back and propagates.
        """
        conn = self._conn()
        inserted = 0
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                """
                INSERT INTO traces (trace_id, request_start_ms, archived_at_ms,
                                    updated_at_ms, dropped_segments,
                                    span_count, error_spans)
                VALUES (?, ?, ?, ?, ?, 0, ?)
                ON CONFLICT(trace_id) DO UPDATE SET
                    request_start_ms = MIN(traces.request_start_ms,
                                           excluded.request_start_ms),
                    updated_at_ms    = excluded.updated_at_ms,
                    dropped_segments = MAX(traces.dropped_segments,
                                           excluded.dropped_segments),
                    error_spans      = MAX(traces.error_spans,
                                           excluded.error_spans)
                """,
                (
                    trace_id,
                    min((s.request_start_ms for s in spans), default=0),
                    archived_at_ms,
                    archived_at_ms,
                    int(dropped_spans),
                    int(error_spans),
                ),
            )
            for span in spans:
                cur = conn.execute(
                    """
                    INSERT OR IGNORE INTO spans
                        (trace_id, span_id, parent_span_id, service, name,
                         request_start_ms, duration_ms, error, status_code,
                         attributes, archived_at_ms)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        trace_id,
                        span.span_id,
                        span.parent_span_id,
                        span.service,
                        span.name,
                        span.request_start_ms,
                        span.duration_ms,
                        1 if span.error else 0,
                        span.status_code,
                        json.dumps(
                            span.attributes, ensure_ascii=False, sort_keys=True
                        ),
                        archived_at_ms,
                    ),
                )
                inserted += cur.rowcount
            total = conn.execute(
                "SELECT COUNT(*) FROM spans WHERE trace_id = ?", (trace_id,)
            ).fetchone()[0]
            conn.execute(
                "UPDATE traces SET span_count = ? WHERE trace_id = ?",
                (total, trace_id),
            )
            conn.execute("COMMIT")
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        return inserted

    # -- reads ---------------------------------------------------------------
    def get_trace(self, trace_id: str) -> Optional[dict]:
        conn = self._conn()
        row = conn.execute(
            """
            SELECT trace_id, request_start_ms, archived_at_ms, updated_at_ms,
                   dropped_segments, span_count, error_spans
            FROM traces WHERE trace_id = ?
            """,
            (trace_id,),
        ).fetchone()
        if row is None:
            return None
        spans = self.get_spans(trace_id)
        span_ids = {s["span_id"] for s in spans}
        missing_parents = sorted(
            {
                s["parent_span_id"]
                for s in spans
                if s["parent_span_id"] and s["parent_span_id"] not in span_ids
            }
        )
        return {
            "trace_id": row[0],
            "request_start_ms": row[1],
            "archived_at_ms": row[2],
            "updated_at_ms": row[3],
            "dropped_segments": row[4],
            "dropped": row[4] > 0,
            "span_count": row[5],
            "error_spans": row[6],
            "spans": spans,
            "missing_parent_span_ids": missing_parents,
        }

    def get_spans(self, trace_id: str) -> List[dict]:
        conn = self._conn()
        rows = conn.execute(
            """
            SELECT span_id, parent_span_id, service, name, request_start_ms,
                   duration_ms, error, status_code, attributes
            FROM spans WHERE trace_id = ?
            ORDER BY request_start_ms, span_id
            """,
            (trace_id,),
        ).fetchall()
        return [
            {
                "span_id": r[0],
                "parent_span_id": r[1],
                "service": r[2],
                "name": r[3],
                "request_start_ms": r[4],
                "duration_ms": r[5],
                "error": bool(r[6]),
                "status_code": r[7],
                "attributes": json.loads(r[8]),
            }
            for r in rows
        ]

    def trace_exists(self, trace_id: str) -> bool:
        conn = self._conn()
        return (
            conn.execute(
                "SELECT 1 FROM traces WHERE trace_id = ?", (trace_id,)
            ).fetchone()
            is not None
        )

    def recent_traces(self, limit: int = 50) -> List[dict]:
        conn = self._conn()
        rows = conn.execute(
            """
            SELECT trace_id, request_start_ms, archived_at_ms, dropped_segments,
                   span_count, error_spans
            FROM traces ORDER BY archived_at_ms DESC LIMIT ?
            """,
            (limit,),
        ).fetchall()
        return [
            {
                "trace_id": r[0],
                "request_start_ms": r[1],
                "archived_at_ms": r[2],
                "dropped": r[3] > 0,
                "dropped_segments": r[3],
                "span_count": r[4],
                "error_spans": r[5],
            }
            for r in rows
        ]

    def archived_ids(self, trace_ids: Iterable[str]) -> List[str]:
        ids = list(trace_ids)
        if not ids:
            return []
        conn = self._conn()
        marks = ",".join("?" * len(ids))
        rows = conn.execute(
            f"SELECT trace_id FROM traces WHERE trace_id IN ({marks})", ids
        ).fetchall()
        return [r[0] for r in rows]

    # -- snapshot reads ------------------------------------------------------
    @contextlib.contextmanager
    def snapshot(self) -> "SnapshotReader":
        """Open a read-only view pinned to one committed point in time.

        The connection takes its WAL snapshot on the first read, so every
        query through it sees the same set of committed rows (including
        rows of pre-existing archives).  Writes committed while the
        snapshot is open keep succeeding and stay invisible to it.
        """
        uri = f"file:{os.path.abspath(self.db_path)}?mode=ro"
        conn = sqlite3.connect(
            uri, uri=True, timeout=30.0, isolation_level=None
        )
        try:
            conn.execute("PRAGMA query_only=ON")
            conn.execute("PRAGMA busy_timeout=30000")
            # In autocommit mode every SELECT would open and immediately
            # close its own read transaction, so later statements could
            # observe rows committed after the query started.  One
            # explicit read-only transaction pins a single WAL snapshot.
            conn.execute("BEGIN")
            # BEGIN alone does not acquire the WAL snapshot; the first
            # read does.  Touch the database now so the snapshot is taken
            # at the moment reading starts, before any query logic runs.
            conn.execute("SELECT 1 FROM traces LIMIT 1").fetchone()
            yield SnapshotReader(conn)
        finally:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            conn.close()


class SnapshotReader:
    """Read-only access to the archive as of one fixed WAL snapshot."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn

    def error_gateway_roots(
        self, start_ms: int, end_ms: int
    ) -> Dict[str, List[str]]:
        """Return ``{trace_id: [root span ids]}`` for gateway 5xx roots.

        A root span has no parent span id and belongs to ``gateway``.
        Only error roots count: a 5xx status flips the error flag at
        ingestion, so this matches the gateway-5xx starting set.  The
        window is the closed interval ``[start_ms, end_ms]`` and is
        matched on the root span's own ``request_start_ms``.
        """
        rows = self._conn.execute(
            """
            SELECT trace_id, span_id FROM spans
            WHERE parent_span_id IS NULL
              AND service = 'gateway'
              AND error = 1
              AND request_start_ms BETWEEN ? AND ?
            ORDER BY trace_id, span_id
            """,
            (start_ms, end_ms),
        ).fetchall()
        roots: Dict[str, List[str]] = {}
        for trace_id, span_id in rows:
            roots.setdefault(trace_id, []).append(span_id)
        return roots

    def spans_by_trace(self, trace_id: str) -> List[dict]:
        rows = self._conn.execute(
            """
            SELECT span_id, parent_span_id, service, name, error
            FROM spans WHERE trace_id = ?
            """,
            (trace_id,),
        ).fetchall()
        return [
            {
                "span_id": r[0],
                "parent_span_id": r[1],
                "service": r[2],
                "name": r[3],
                "error": bool(r[4]),
            }
            for r in rows
        ]

    def trace_span_counts(
        self, trace_ids: Iterable[str]
    ) -> Dict[str, int]:
        ids = list(trace_ids)
        if not ids:
            return {}
        marks = ",".join("?" * len(ids))
        rows = self._conn.execute(
            f"SELECT trace_id, span_count FROM traces "
            f"WHERE trace_id IN ({marks})",
            ids,
        ).fetchall()
        return {r[0]: int(r[1]) for r in rows}
