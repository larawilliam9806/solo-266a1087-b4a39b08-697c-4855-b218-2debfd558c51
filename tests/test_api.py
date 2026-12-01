"""HTTP behaviour: validation, status codes, lookup, idempotence."""

from __future__ import annotations


def payload(trace_id, span_id, start, **extra):
    body = {
        "trace_id": trace_id,
        "span_id": span_id,
        "request_start_ms": start,
        "service": "gateway",
        **extra,
    }
    return body


def test_health(client):
    assert client.get("/healthz").json() == {"status": "ok"}


def test_report_and_lookup(client, clock):
    start = clock.now - 1_000
    r = client.post("/spans", json=payload("abc", "gw", start, error=True))
    assert r.status_code == 200
    assert r.json()["accepted"] is True

    r = client.post(
        "/spans",
        json=payload("abc", "child", start + 1, parent_span_id="gw"),
    )
    assert r.json()["archived"] is True

    trace = client.get("/traces/abc").json()
    assert trace["span_count"] == 2
    assert trace["error_spans"] == 1
    assert trace["dropped"] is False
    # The value ops actually need: which parent spans never reported.
    assert trace["missing_parent_span_ids"] == []


def test_missing_parent_span_reported(client, clock):
    start = clock.now - 1_000
    client.post(
        "/spans",
        json=payload("abc", "child", start + 1, parent_span_id="gw", error=True),
    )
    trace = client.get("/traces/abc").json()
    assert trace["missing_parent_span_ids"] == ["gw"]


def test_unknown_trace_is_404(client):
    r = client.get("/traces/nope")
    assert r.status_code == 404
    assert r.json()["detail"]["trace_id"] == "nope"


def test_camel_case_aliases_accepted(client, clock):
    start = clock.now - 1_000
    r = client.post(
        "/spans",
        json={
            "traceId": "t",
            "spanId": "s",
            "parentSpanId": "p",
            "requestStartMs": start,
            "statusCode": 503,
        },
    )
    assert r.status_code == 200
    trace = client.get("/traces/t").json()
    assert trace["spans"][0]["error"] is True  # inferred from the 5xx


def test_validation_error_is_422(client):
    r = client.post("/spans", json={"trace_id": "t"})
    assert r.status_code == 422


def test_batch_counts_and_idempotence(client, clock):
    start = clock.now - 1_000
    spans = [
        payload("t", "gw", start, error=True),
        payload("t", "child", start + 1, parent_span_id="gw"),
        payload("t", "gw", start, error=True),  # duplicate
    ]
    r = client.post("/spans/batch", json={"spans": spans})
    assert r.status_code == 200
    body = r.json()
    assert body["accepted"] == 2
    assert body["duplicate"] == 1
    assert client.get("/traces/t").json()["span_count"] == 2


def test_expired_report_is_accepted_but_not_stored(client, clock, settings):
    start = clock.now - settings.retention_ms - 5_000
    r = client.post("/spans", json=payload("t", "gw", start, error=True))
    assert r.status_code == 200
    assert r.json()["status"] == "expired"
    assert client.get("/traces/t").status_code == 404


def test_write_failure_returns_503(client, clock, sampler, monkeypatch):
    def boom(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(sampler._store, "write_trace", boom)
    start = clock.now - 1_000
    r = client.post("/spans", json=payload("t", "gw", start, error=True))
    assert r.status_code == 503
    assert r.json()["retry"] is True
    # The segment is still staged so the client can re-report it.
    assert sampler.staged_summary("t")["staged_spans"] == 1


def test_stats(client):
    body = client.get("/stats").json()
    assert body["max_staged_spans"] >= 1
    assert body["retention_ms"] >= 1
    assert body["attribution_cache"]["max_entries"] >= 1
    assert body["attribution_cache"]["hits"] >= 0


def test_recent_traces(client, clock):
    start = clock.now - 1_000
    client.post("/spans", json=payload("t1", "a", start, error=True))
    client.post("/spans", json=payload("t2", "a", start, error=True))
    body = client.get("/traces").json()
    ids = {t["trace_id"] for t in body["traces"]}
    assert {"t1", "t2"} <= ids


def test_attributions_endpoint(client, clock):
    start = clock.now - 1_000
    client.post(
        "/spans",
        json=payload("t1", "gw", start, name="entry", error=True),
    )
    client.post(
        "/spans",
        json=payload(
            "t1", "pay", start + 1,
            parent_span_id="gw", service="payment", name="charge", error=True,
        ),
    )
    r = client.get(
        "/attributions",
        params={"start_ms": start - 10, "end_ms": start + 10},
    )
    assert r.status_code == 200
    body = r.json()
    assert body["start_ms"] == start - 10
    assert body["end_ms"] == start + 10
    assert body["trace_count"] == 1
    assert body["group_count"] == 1
    group = body["groups"][0]
    assert group["service"] == "payment"
    assert group["operation"] == "charge"
    assert group["trace_count"] == 1
    assert group["sample_trace_id"] == "t1"
    # The sample trace id is revisitable through the existing endpoint.
    assert client.get(f"/traces/{group['sample_trace_id']}").status_code == 200


def test_attributions_requires_window_params(client):
    r = client.get("/attributions")
    assert r.status_code == 422


def test_attributions_rejects_reversed_window(client, clock):
    now = clock.now
    r = client.get(
        "/attributions", params={"start_ms": now, "end_ms": now - 1}
    )
    assert r.status_code == 422
    assert r.json()["detail"]["end_ms"] == now - 1


def test_attributions_empty_window(client):
    r = client.get(
        "/attributions", params={"start_ms": 1000, "end_ms": 2000}
    )
    assert r.status_code == 200
    body = r.json()
    assert body["trace_count"] == 0
    assert body["groups"] == []


def test_attributions_reflect_late_report_on_next_query(client, clock):
    start = clock.now - 1_000
    client.post("/spans", json=payload("t", "gw", start, error=True))
    params = {"start_ms": start - 10, "end_ms": start + 10}
    first = client.get("/attributions", params=params).json()
    assert first["groups"][0]["service"] == "gateway"

    client.post(
        "/spans",
        json=payload(
            "t", "pay", start + 2,
            parent_span_id="gw", service="payment", name="charge", error=True,
        ),
    )
    second = client.get("/attributions", params=params).json()
    assert second["groups"][0]["service"] == "payment"
