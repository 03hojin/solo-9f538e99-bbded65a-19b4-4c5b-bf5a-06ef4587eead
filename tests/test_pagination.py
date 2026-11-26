"""End-to-end tests for paged batch results.

A paged batch snapshots every query result *inside PostgreSQL* at execution
time (CREATE TABLE ... AS EXECUTE), so the receipt carries only per-query row
counts and the application never buffers the whole detail. Pages are then
served by batch_id / query_index / page number.

Covered here: receipt shape (counts only, original metadata kept), in-order
page fetching, the 200-row page cap, source-record updates vs unread pages,
connection-saturation behaviour (one idle connection serves unread pages,
both busy still serve already-read pages), receipt eviction cleanup, failure
handling (no paging offered), and the 100k-row memory profile.
"""
from __future__ import annotations

import psycopg
import pytest

from app import state


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------
def put_binding(client, session, name, *, template=None, sql=None):
    body = {}
    if template:
        body["template"] = template
    if sql:
        body["sql"] = sql
    return client.put(f"/api/sessions/{session}/bindings/{name}", json=body)


def qitem(session, name, params, *, arrival=0, duration=1, deadline=10, **extra):
    item = {
        "session": session,
        "name": name,
        "params": params,
        "arrival_tick": arrival,
        "duration_ticks": duration,
        "deadline_tick": deadline,
    }
    item.update(extra)
    return item


def paged_batch(client, items, *, page_size=5, max_prepares=8, **kw):
    body = {
        "queries": items,
        "max_prepares": max_prepares,
        "paginate": True,
        "page_size": page_size,
    }
    body.update(kw)
    return client.post("/api/batches", json=body)


def db_exec(sql, params=None):
    """Run SQL through a separate (publisher-side) connection."""
    with psycopg.connect(state.settings.database_url, autocommit=True) as conn:
        return conn.execute(sql, params or [])


def snapshot_tables(prefix="rps_"):
    rows = db_exec(
        "SELECT tablename FROM pg_tables "
        "WHERE schemaname = current_schema() AND left(tablename, 4) = %s",
        [prefix],
    ).fetchall()
    return sorted(r[0] for r in rows)


def insert_rows(service, first_id, count, status="success"):
    db_exec("DELETE FROM deployments WHERE service = %s", [service])
    db_exec(
        "INSERT INTO deployments "
        "(id, service, version, environment, status, deployed_at, deployed_by) "
        "SELECT %s + g, %s, 'v9.9.9', 'prod', %s, "
        "       timestamp '2026-11-20 00:00' + (g || ' seconds')::interval, 'loadgen' "
        "FROM generate_series(1, %s) g",
        [first_id, service, status, count],
    )


# ---------------------------------------------------------------------------
# receipt shape: counts only + original metadata
# ---------------------------------------------------------------------------
def test_paged_receipt_counts_only_and_metadata_kept(client):
    put_binding(client, "pub", "svc", template="deployments_by_service")
    resp = paged_batch(
        client,
        [qitem("pub", "svc", {"service": "api-gateway"}, duration=2, deadline=2)],
        page_size=5,
        max_prepares=1,
    )
    assert resp.status_code == 200, resp.text
    rec = resp.json()
    assert rec["status"] == "completed"

    pag = rec["pagination"]
    assert pag["requested"] is True and pag["enabled"] is True
    assert pag["page_size"] == 5 and pag["max_page_rows"] == 200
    assert pag["detail_rows_in_response"] == 0
    assert pag["total_rows"] == 21

    q0 = rec["queries"][0]
    # Original metadata preserved ...
    assert q0["status"] == "success"
    assert isinstance(q0["backend_pid"], int) and q0["backend_pid"] > 0
    assert q0["prepare_count"] == 1 and q0["cache_hit"] is False
    assert q0["start_tick"] == 0 and q0["end_tick"] == 2
    assert q0["statement_name"].startswith("rq_")
    assert "id" in q0["columns"] and "service" in q0["columns"]
    # ... but results only list the row count: no detail rows anywhere.
    assert q0["row_count"] == 21
    assert "rows" not in q0 and "records" not in q0
    assert q0["paged"] is True
    assert q0["pagination"]["page_count"] == 5
    assert q0["pagination"]["first_page_url"].endswith("/pages/1")
    # Scheduling/PREPARE accounting is unchanged.
    assert rec["actual_prepares"] == 1
    # Receipt generation buffered no detail rows in the app.
    assert len(state.runtime.page_cache) == 0

    # History detail keeps the same shape (metadata + counts, no detail rows).
    hist = client.get(f"/api/batches/{rec['batch_id']}").json()
    assert hist["pagination"]["enabled"] is True
    hq = hist["queries"][0]
    assert hq["row_count"] == 21 and "rows" not in hq and "records" not in hq
    assert hq["backend_pid"] == q0["backend_pid"]


def test_paged_batch_uses_same_schedule_and_prepare_budget(client):
    # Two tight parallel queries still spread over the two connections, and a
    # too-small PREPARE budget still rejects before any execution.
    put_binding(client, "pub", "svc", template="deployments_by_service")
    put_binding(client, "pub", "ver", template="deployments_by_version")
    items = [
        qitem("pub", "svc", {"service": "api-gateway"}, duration=2, deadline=2),
        qitem("pub", "ver", {"version": "v2.0.1"}, duration=2, deadline=2),
    ]

    # Cold cache: both queries must PREPARE on their connection -> budget 1
    # cannot work, and the rejection happens before any snapshot is created.
    rejected = paged_batch(client, items, page_size=50, max_prepares=1)
    assert rejected.status_code == 422
    body = rejected.json()
    assert body["status"] == "rejected"
    assert body["pagination"]["requested"] is True
    assert body["pagination"]["enabled"] is False
    assert body["pagination"]["reason"] == "rejected"
    assert snapshot_tables() == []  # rejection happens before any snapshot

    resp = paged_batch(client, items, page_size=50, max_prepares=2)
    assert resp.status_code == 200, resp.text
    rec = resp.json()
    assert {q["connection"] for q in rec["queries"]} == {0, 1}
    assert rec["actual_prepares"] == 2
    assert all("rows" not in q and "records" not in q for q in rec["queries"])


# ---------------------------------------------------------------------------
# fetching pages
# ---------------------------------------------------------------------------
def test_pages_follow_original_order(client):
    put_binding(client, "pub", "svc", template="deployments_by_service")
    # Non-paged reference run: the exact original order.
    ref = client.post(
        "/api/batches",
        json={
            "queries": [qitem("pub", "svc", {"service": "api-gateway"})],
            "max_prepares": 1,
        },
    ).json()
    expected = ref["queries"][0]["records"]
    assert len(expected) == 21

    rec = paged_batch(
        client, [qitem("pub", "svc", {"service": "api-gateway"})],
        page_size=5, max_prepares=1,
    ).json()
    bid = rec["batch_id"]

    got, sizes = [], []
    for page in range(1, 6):
        resp = client.get(f"/api/batches/{bid}/queries/0/pages/{page}")
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["row_count"] == 21 and body["page_count"] == 5
        assert body["page"] == page and body["page_size"] == 5
        assert len(body["records"]) <= 5
        sizes.append(len(body["records"]))
        got.extend(body["records"])
    assert sizes == [5, 5, 5, 5, 1]
    assert got == expected  # identical detail, identical order

    # Second query of a multi-query batch pages independently.
    put_binding(client, "pub", "ver", template="deployments_by_version")
    rec2 = paged_batch(
        client,
        [
            qitem("pub", "svc", {"service": "auth-service"}, duration=1, deadline=5),
            qitem("pub", "ver", {"version": "v2.0.1"}, duration=1, deadline=5),
        ],
        page_size=4,
        max_prepares=2,
    ).json()
    bid2 = rec2["batch_id"]
    assert rec2["queries"][0]["row_count"] == 21
    q1_rows = rec2["queries"][1]["row_count"]
    assert q1_rows >= 1
    p1 = client.get(f"/api/batches/{bid2}/queries/1/pages/1").json()
    assert p1["query_index"] == 1 and len(p1["records"]) == min(4, q1_rows)
    assert all(r["version"] == "v2.0.1" for r in p1["records"])


def test_page_size_defaults_to_200_and_is_capped(client):
    put_binding(client, "pub", "svc", template="deployments_by_service")
    body = {
        "queries": [qitem("pub", "svc", {"service": "api-gateway"})],
        "max_prepares": 1,
        "paginate": True,
    }
    rec = client.post("/api/batches", json=body).json()
    pag = rec["pagination"]
    assert pag["page_size"] == 200 and pag["max_page_rows"] == 200
    assert rec["queries"][0]["pagination"]["page_count"] == 1  # 21 rows fit one page
    page = client.get(f"/api/batches/{rec['batch_id']}/queries/0/pages/1").json()
    assert len(page["records"]) == 21  # one page holds all 21 rows (<= 200)

    too_big = paged_batch(
        client, [qitem("pub", "svc", {"service": "api-gateway"})], page_size=201
    )
    assert too_big.status_code == 422
    zero = paged_batch(
        client, [qitem("pub", "svc", {"service": "api-gateway"})], page_size=0
    )
    assert zero.status_code == 422


def test_page_endpoint_errors(client):
    put_binding(client, "pub", "svc", template="deployments_by_service")
    rec = paged_batch(
        client, [qitem("pub", "svc", {"service": "api-gateway"})],
        page_size=5, max_prepares=1,
    ).json()
    bid = rec["batch_id"]

    assert client.get(f"/api/batches/{bid}/queries/0/pages/0").status_code == 422

    oob = client.get(f"/api/batches/{bid}/queries/0/pages/6")
    assert oob.status_code == 404
    assert oob.json()["detail"]["code"] == "page_out_of_range"

    bad_query = client.get(f"/api/batches/{bid}/queries/1/pages/1")
    assert bad_query.status_code == 404
    assert bad_query.json()["detail"]["code"] == "pagination_not_available"

    missing = client.get("/api/batches/nope123/queries/0/pages/1")
    assert missing.status_code == 404
    assert missing.json()["detail"]["code"] == "pagination_not_available"

    # A non-paged batch does not serve pages either.
    plain = client.post(
        "/api/batches",
        json={
            "queries": [qitem("pub", "svc", {"service": "api-gateway"})],
            "max_prepares": 1,
        },
    ).json()
    not_paged = client.get(f"/api/batches/{plain['batch_id']}/queries/0/pages/1")
    assert not_paged.status_code == 404
    assert not_paged.json()["detail"]["code"] == "pagination_not_available"


# ---------------------------------------------------------------------------
# source-record updates vs snapshot pages
# ---------------------------------------------------------------------------
def test_source_update_unread_pages_keep_original_values(client):
    insert_rows("mutable-svc", 500000, 25)
    try:
        put_binding(client, "pub", "svc", template="deployments_by_service")
        rec = paged_batch(
            client, [qitem("pub", "svc", {"service": "mutable-svc"})],
            page_size=5, max_prepares=1,
        ).json()
        bid = rec["batch_id"]
        assert rec["queries"][0]["row_count"] == 25

        first = client.get(f"/api/batches/{bid}/queries/0/pages/1").json()
        assert len(first["records"]) == 5
        assert all(r["status"] == "success" for r in first["records"])

        # Publisher updates the source rows after the batch was accepted.
        db_exec("UPDATE deployments SET status = 'tampered' WHERE service = 'mutable-svc'")
        live = client.get(
            "/api/deployments", params={"service": "mutable-svc", "limit": 1}
        ).json()
        assert live["records"][0]["status"] == "tampered"  # source really changed

        # Unread pages still serve the original (snapshot) values ...
        for page in (2, 3, 4, 5):
            body = client.get(f"/api/batches/{bid}/queries/0/pages/{page}").json()
            assert body["records"], page
            assert all(r["status"] == "success" for r in body["records"])
        # ... and re-reading page 1 is still the original content.
        again = client.get(f"/api/batches/{bid}/queries/0/pages/1").json()
        assert all(r["status"] == "success" for r in again["records"])
        assert again["records"] == first["records"]
    finally:
        db_exec("DELETE FROM deployments WHERE service = 'mutable-svc'")


# ---------------------------------------------------------------------------
# connection saturation
# ---------------------------------------------------------------------------
def test_any_idle_connection_serves_unread_pages(client):
    put_binding(client, "pub", "svc", template="deployments_by_service")
    rec = paged_batch(
        client, [qitem("pub", "svc", {"service": "api-gateway"})],
        page_size=5, max_prepares=1,
    ).json()
    bid = rec["batch_id"]
    s0, s1 = state.runtime.slots

    assert s0.lock.acquire(blocking=False)
    try:
        body = client.get(f"/api/batches/{bid}/queries/0/pages/2")
        assert body.status_code == 200, body.text
        assert body.json()["connection"] == 1  # served by the idle connection
        assert body.json()["served_from"] == "snapshot_table"
        assert len(body.json()["records"]) == 5
    finally:
        s0.lock.release()

    assert s1.lock.acquire(blocking=False)
    try:
        body = client.get(f"/api/batches/{bid}/queries/0/pages/3")
        assert body.status_code == 200, body.text
        assert body.json()["connection"] == 0
    finally:
        s1.lock.release()


def test_both_connections_busy_cached_pages_still_readable(client):
    put_binding(client, "pub", "svc", template="deployments_by_service")
    rec = paged_batch(
        client, [qitem("pub", "svc", {"service": "api-gateway"})],
        page_size=5, max_prepares=1,
    ).json()
    bid = rec["batch_id"]

    first = client.get(f"/api/batches/{bid}/queries/0/pages/1")
    assert first.status_code == 200

    s0, s1 = state.runtime.slots
    assert s0.lock.acquire(blocking=False)
    assert s1.lock.acquire(blocking=False)
    try:
        # Already-read page: served from the bounded page cache.
        again = client.get(f"/api/batches/{bid}/queries/0/pages/1")
        assert again.status_code == 200, again.text
        assert again.json()["served_from"] == "page_cache"
        assert again.json()["records"] == first.json()["records"]
        # Unread page: cannot be fetched while both connections are busy.
        unread = client.get(f"/api/batches/{bid}/queries/0/pages/2")
        assert unread.status_code == 409
        assert unread.json()["detail"]["code"] == "connections_busy"
    finally:
        s0.lock.release()
        s1.lock.release()

    # Connections free again -> the same unread page is readable.
    ok = client.get(f"/api/batches/{bid}/queries/0/pages/2")
    assert ok.status_code == 200 and len(ok.json()["records"]) == 5


# ---------------------------------------------------------------------------
# eviction cleanup
# ---------------------------------------------------------------------------
def test_receipt_eviction_cleans_pagination_data(client):
    put_binding(client, "pub", "svc", template="deployments_by_service")
    store = state.runtime.store
    old_limit = store._limit
    store._limit = 2  # shrink the history so eviction happens within the test
    try:
        rec = paged_batch(
            client, [qitem("pub", "svc", {"service": "api-gateway"})],
            page_size=5, max_prepares=1,
        ).json()
        bid = rec["batch_id"]
        table = f"rps_{bid}_0"
        assert table in snapshot_tables()
        assert state.runtime.pages.get(bid) is not None
        assert client.get(f"/api/batches/{bid}/queries/0/pages/1").status_code == 200
        assert len(state.runtime.page_cache) == 1

        # Two more batches push the paged receipt out of the bounded history.
        for _ in range(2):
            r = client.post(
                "/api/batches",
                json={
                    "queries": [qitem("pub", "svc", {"service": "api-gateway"})],
                    "max_prepares": 1,
                },
            )
            assert r.status_code == 200

        assert client.get(f"/api/batches/{bid}").status_code == 404  # evicted
        assert state.runtime.pages.get(bid) is None  # metadata gone
        assert table not in snapshot_tables()  # snapshot table dropped
        assert len(state.runtime.page_cache) == 0  # cached pages purged
        gone = client.get(f"/api/batches/{bid}/queries/0/pages/1")
        assert gone.status_code == 404
        assert gone.json()["detail"]["code"] == "pagination_not_available"
    finally:
        store._limit = old_limit


# ---------------------------------------------------------------------------
# eligibility + failure handling
# ---------------------------------------------------------------------------
def test_pagination_requires_as_is_template_binding(client):
    put_binding(client, "c1", "q", sql="SELECT id FROM deployments WHERE service = $1")
    resp = paged_batch(client, [qitem("c1", "q", ["api-gateway"])])
    assert resp.status_code == 422
    assert resp.json()["detail"]["code"] == "pagination_not_supported"

    # Template chosen but SQL overridden -> not "as-is".
    put_binding(
        client, "c1", "q2",
        template="deployments_by_service",
        sql="SELECT id FROM deployments WHERE service = $1",
    )
    resp2 = paged_batch(client, [qitem("c1", "q2", ["api-gateway"])])
    assert resp2.status_code == 422
    assert resp2.json()["detail"]["code"] == "pagination_not_supported"

    # Mixed batch: one as-is template + one custom SQL -> whole batch 422.
    put_binding(client, "c1", "q3", template="deployments_by_service")
    resp3 = paged_batch(
        client,
        [
            qitem("c1", "q3", {"service": "api-gateway"}),
            qitem("c1", "q", ["api-gateway"]),
        ],
    )
    assert resp3.status_code == 422
    assert len(resp3.json()["detail"]["queries"]) == 1
    assert snapshot_tables() == []


def test_failed_batch_offers_no_pagination(client):
    put_binding(client, "pub", "svc", template="deployments_by_service")
    put_binding(client, "pub", "day", template="deployments_by_date")
    items = [
        qitem("pub", "svc", {"service": "api-gateway"}, duration=1, deadline=10),
        # Invalid date literal -> EXECUTE fails at snapshot time.
        qitem("pub", "day", {"date": "not-a-date"}, duration=1, deadline=10),
    ]
    resp = paged_batch(client, items, max_prepares=4)
    assert resp.status_code == 500, resp.text
    rec = resp.json()
    assert rec["status"] == "error"
    pag = rec["pagination"]
    assert pag["requested"] is True and pag["enabled"] is False
    assert pag["reason"] == "execution_or_snapshot_failed"

    bid = rec["batch_id"]
    assert state.runtime.pages.get(bid) is None
    # No snapshot tables left behind for the failed batch.
    assert [t for t in snapshot_tables() if t.startswith(f"rps_{bid}_")] == []
    assert client.get(f"/api/batches/{bid}/queries/0/pages/1").status_code == 404


def test_plan_and_envelope_with_paginate(client):
    put_binding(client, "pub", "svc", template="deployments_by_service")
    plan = client.post(
        "/api/batches/plan",
        json={
            "queries": [qitem("pub", "svc", {"service": "api-gateway"})],
            "max_prepares": 1,
            "paginate": True,
        },
    )
    assert plan.status_code == 200
    body = plan.json()
    assert body["status"] == "preview_feasible"
    assert body["pagination"]["requested"] is True
    assert body["pagination"]["enabled"] is False
    assert body["pagination"]["reason"] == "dry_run_preview"
    assert snapshot_tables() == []  # previews never snapshot

    env = client.post(
        "/api/batches/submit",
        json={
            "queries": [qitem("pub", "svc", {"service": "api-gateway"})],
            "max_prepares": 1,
            "paginate": True,
            "page_size": 7,
        },
    )
    assert env.status_code == 200
    payload = env.json()
    assert payload["ok"] is True
    assert payload["result"]["pagination"]["enabled"] is True
    assert payload["result"]["queries"][0]["pagination"]["page_count"] == 3


# ---------------------------------------------------------------------------
# memory profile: buffered body does not grow with total result rows
# ---------------------------------------------------------------------------
def test_large_result_app_buffer_stays_flat(client):
    insert_rows("bulk-svc", 600000, 1000)
    try:
        put_binding(client, "pub", "svc", template="deployments_by_service")
        resp = paged_batch(
            client, [qitem("pub", "svc", {"service": "bulk-svc"})],
            page_size=200, max_prepares=1,
        )
        assert resp.status_code == 200, resp.text
        rec = resp.json()
        q0 = rec["queries"][0]
        assert q0["row_count"] == 1000
        assert q0["pagination"]["page_count"] == 5
        assert "rows" not in q0 and "records" not in q0
        # Receipt generation pulled no detail rows into the app.
        assert rec["pagination"]["detail_rows_in_response"] == 0
        assert len(state.runtime.page_cache) == 0
        # Registry holds metadata only (no row payloads).
        entry = state.runtime.pages.get(rec["batch_id"])
        assert entry is not None and entry.queries[0].row_count == 1000
        assert not hasattr(entry.queries[0], "records")

        total = 0
        for page in range(1, 6):
            body = client.get(f"/api/batches/{rec['batch_id']}/queries/0/pages/{page}").json()
            assert len(body["records"]) == 200
            total += len(body["records"])
        assert total == 1000
        # Read cache is bounded by page count, not by rows.
        assert len(state.runtime.page_cache) <= state.settings.page_cache_pages
    finally:
        db_exec("DELETE FROM deployments WHERE service = 'bulk-svc'")


@pytest.mark.slow
def test_hundred_thousand_rows_stay_server_side(client):
    insert_rows("huge-svc", 700000, 100_000)
    try:
        put_binding(client, "pub", "svc", template="deployments_by_service")
        resp = paged_batch(
            client, [qitem("pub", "svc", {"service": "huge-svc"})],
            page_size=200, max_prepares=1,
        )
        assert resp.status_code == 200, resp.text
        rec = resp.json()
        q0 = rec["queries"][0]
        assert q0["row_count"] == 100_000
        assert q0["pagination"]["page_count"] == 500
        assert "rows" not in q0 and "records" not in q0
        # The receipt body stays tiny even with 100k rows behind it.
        assert len(resp.content) < 20_000
        assert len(state.runtime.page_cache) == 0

        bid = rec["batch_id"]
        first = client.get(f"/api/batches/{bid}/queries/0/pages/1").json()
        last = client.get(f"/api/batches/{bid}/queries/0/pages/500").json()
        assert len(first["records"]) == 200 and len(last["records"]) == 200
        # deployed_at DESC, id DESC: newest id first, oldest id last.
        assert first["records"][0]["id"] == 700000 + 100_000
        assert last["records"][-1]["id"] == 700001
        # Only the two fetched pages are buffered, not 100k rows.
        assert len(state.runtime.page_cache) == 2
    finally:
        db_exec("DELETE FROM deployments WHERE service = 'huge-svc'")
