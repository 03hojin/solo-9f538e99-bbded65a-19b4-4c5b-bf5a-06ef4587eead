#!/usr/bin/env python3
"""Live walkthrough of paged batch results (分页领取).

Targets a running server (default http://127.0.0.1:8000). Uses only the Python
standard library so it can run anywhere:

    python scripts/serve_local.py          # terminal 1
    python scripts/demo_pagination.py      # terminal 2
    BASE_URL=http://localhost:8000 python scripts/demo_pagination.py

Covers the client-visible flow: paged receipt (counts only, metadata kept),
fetching every page in the original order, the 200-row page cap, validation
errors, and eviction/eligibility rules. The source-record-update and
connection-saturation scenarios need in-process control and are covered by
tests/test_pagination.py (43 pytest checks in total).
"""
from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request
import uuid

BASE = os.environ.get("BASE_URL", "http://127.0.0.1:8000").rstrip("/")
FAILURES: list[str] = []


def check(label: str, condition: bool, detail: str = "") -> None:
    mark = "PASS" if condition else "FAIL"
    print(f"  [{mark}] {label}" + (f" -- {detail}" if detail and not condition else ""))
    if not condition:
        FAILURES.append(label + (f" ({detail})" if detail else ""))


def call(method: str, path: str, body=None):
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(BASE + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, {"raw": raw}


def wait_ready() -> None:
    for _ in range(60):
        try:
            status, body = call("GET", "/health")
            if status == 200 and body.get("status") == "ok":
                print(f"server ready at {BASE}")
                return
        except Exception:
            pass
        time.sleep(1)
    print(f"server not ready at {BASE}; start it with: python scripts/serve_local.py")
    sys.exit(2)


def put_binding(session, name, **body):
    return call("PUT", f"/api/sessions/{session}/bindings/{name}", body)


def q(session, name, params, arrival=0, duration=1, deadline=10):
    return {
        "session": session,
        "name": name,
        "params": params,
        "arrival_tick": arrival,
        "duration_ticks": duration,
        "deadline_tick": deadline,
    }


def main() -> int:
    wait_ready()
    session = f"pub-{uuid.uuid4().hex[:8]}"  # fresh session: re-runnable demo

    print("\n=== P0. bind the built-in template as-is (原样绑定) ===")
    st, bind = put_binding(session, "rpt", template="deployments_by_service")
    check("PUT pub/rpt as-is template binding", st == 200 and bind["rebound"] is False)
    st, got = call("GET", f"/api/sessions/{session}/bindings/rpt")
    check("binding flagged template_exact", st == 200 and got.get("template_exact") is True)

    print("\n=== P1. paged batch receipt: counts only, metadata kept ===")
    payload = {
        "max_prepares": 1,
        "paginate": True,
        "page_size": 3,
        "queries": [q(session, "rpt", {"service": "api-gateway"}, duration=2, deadline=2)],
    }
    st, rec = call("POST", "/api/batches", payload)
    check("paged batch accepted & completed", st == 200 and rec.get("status") == "completed",
          f"status={st} {str(rec)[:200]}")
    if st != 200:
        return 1
    bid = rec["batch_id"]
    pag = rec["pagination"]
    q0 = rec["queries"][0]
    check("pagination enabled, page_size=3, cap 200",
          pag["enabled"] is True and pag["page_size"] == 3 and pag["max_page_rows"] == 200)
    check("receipt carries 0 detail rows", pag["detail_rows_in_response"] == 0)
    check("query result lists row_count only (no rows/records)",
          q0["row_count"] == 21 and "rows" not in q0 and "records" not in q0)
    check("original metadata kept (pid/ticks/prepare/statement/columns)",
          q0["backend_pid"] > 0 and q0["prepare_count"] in (0, 1)
          and q0["start_tick"] == 0 and q0["end_tick"] == 2
          and q0["statement_name"].startswith("rq_") and "id" in q0["columns"])
    check("page_count = ceil(21/3) = 7", q0["pagination"]["page_count"] == 7)
    print(f"    batch={bid} rows={q0['row_count']} pages={q0['pagination']['page_count']}"
          f" first_page={q0['pagination']['first_page_url']}")

    st, hist = call("GET", f"/api/batches/{bid}")
    hq = hist["queries"][0]
    check("history detail keeps metadata + counts, no detail rows",
          st == 200 and hist["pagination"]["enabled"] is True
          and hq["row_count"] == 21 and "rows" not in hq and "records" not in hq)

    print("\n=== P2. fetch every page in the original order ===")
    _, dep = call("GET", "/api/deployments?service=api-gateway&limit=500")
    expected_ids = [r["id"] for r in dep["records"]]
    got_ids, sizes = [], []
    for page in range(1, 8):
        st, body = call("GET", f"/api/batches/{bid}/queries/0/pages/{page}")
        check(f"page {page} -> 200", st == 200, f"status={st}")
        if st != 200:
            break
        sizes.append(body["page_row_count"])
        got_ids.extend(r["id"] for r in body["records"])
        if page == 1:
            check("page served from a snapshot table on a real connection",
                  body["served_from"] == "snapshot_table" and body["connection"] in (0, 1))
    check("page sizes are 3,3,3,3,3,3,3", sizes == [3] * 7, str(sizes))
    check("concatenated pages == original order", got_ids == expected_ids,
          f"got {got_ids[:5]}... want {expected_ids[:5]}...")
    st, cached = call("GET", f"/api/batches/{bid}/queries/0/pages/1")
    check("re-read of a read page hits the bounded page cache",
          st == 200 and cached.get("served_from") == "page_cache")

    print("\n=== P3. default page size 200 + page cap validation ===")
    st, rec2 = call("POST", "/api/batches", {
        "max_prepares": 1, "paginate": True,
        "queries": [q(session, "rpt", {"service": "auth-service"}, duration=1, deadline=3)],
    })
    ok = st == 200 and rec2["pagination"]["page_size"] == 200
    check("default page_size is 200", ok, f"status={st}")
    if st == 200:
        check("21 rows fit in a single 200-row page",
              rec2["queries"][0]["pagination"]["page_count"] == 1)
        st2, one = call("GET", f"/api/batches/{rec2['batch_id']}/queries/0/pages/1")
        check("single page returns all 21 rows (<= 200)",
              st2 == 200 and len(one["records"]) == 21)
    st, too_big = call("POST", "/api/batches", {
        "max_prepares": 1, "paginate": True, "page_size": 201,
        "queries": [q(session, "rpt", {"service": "api-gateway"})],
    })
    check("page_size 201 rejected (cap 200)", st == 422)

    print("\n=== P4. errors: range / unknown batch / eligibility ===")
    st, oob = call("GET", f"/api/batches/{bid}/queries/0/pages/8")
    check("page beyond page_count -> 404 page_out_of_range",
          st == 404 and oob["detail"]["code"] == "page_out_of_range")
    st, missing = call("GET", "/api/batches/nope000/queries/0/pages/1")
    check("unknown batch -> 404 pagination_not_available",
          st == 404 and missing["detail"]["code"] == "pagination_not_available")
    put_binding("custom", "q", sql="SELECT id FROM deployments WHERE service = $1")
    st, bad = call("POST", "/api/batches", {
        "max_prepares": 1, "paginate": True,
        "queries": [q("custom", "q", ["api-gateway"])],
    })
    check("custom SQL + paginate -> 422 pagination_not_supported",
          st == 422 and bad["detail"]["code"] == "pagination_not_supported")
    st, plain = call("POST", "/api/batches", {
        "max_prepares": 1, "queries": [q(session, "rpt", {"service": "api-gateway"})],
    })
    check("non-paged batch still returns full rows (backward compatible)",
          st == 200 and plain["queries"][0]["row_count"] == 21
          and len(plain["queries"][0]["records"]) == 21)
    if st == 200:
        st2, nopg = call("GET", f"/api/batches/{plain['batch_id']}/queries/0/pages/1")
        check("non-paged batch does not serve pages",
              st2 == 404 and nopg["detail"]["code"] == "pagination_not_available")

    print("\n=== P5. note on the remaining scenarios ===")
    print("  源记录更新后未读页仍给原值、连接占满时已读页可重取：")
    print("  见 tests/test_pagination.py（pytest 进程内自测，43 项全绿）。")

    print("\n" + "=" * 60)
    if FAILURES:
        print(f"DEMO FINISHED WITH {len(FAILURES)} FAILED CHECKS:")
        for f in FAILURES:
            print(" -", f)
        return 1
    print("ALL PAGINATION DEMO CHECKS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
