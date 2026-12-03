"""End-to-end self-test for the delivery-report API (prepare-once contract).

Verifies the behaviors required by the optimized /reports/daily:

1. The mixed large/small sample is seeded (BIG = 10_000 pieces, SML/TINY and
   the original SHA/BJ/GZ sites) and report values match the raw waybills.
2. **One PREPARE per physical connection, reused across caliber/version
   switches.** Sequential bursts under piece_count and total_weight_kg are
   grouped by backend_pid: every physical connection keeps prepare counter
   constant at 1 and every post-switch execution reports
   ``prepared_statement_reused=true``. ``/debug/pool`` cross-checks the real
   server-side ``pg_prepared_statements``: each connection holds exactly one
   statement named ``report_daily`` (no version suffix).
3. While an old-version query runs on one connection, a new-version query
   runs on the other; the running query keeps its admission-time caliber.
4. A query queued behind two busy connections keeps the caliber snapshotted
   at admission even when a new version is published while it waits.
5. Switching caliber never replaces/re-prepares the statement; response
   fields keep the original report format.
6. A failing query returns HTTP 500 and the pool recovers the slot; the
   replacement physical connection prepares the statement once more and
   later queries work.
7. ``/debug/explain`` shows the real plans: a small-station piece count uses
   only ``idx_waybills_site`` (Index Only Scan, no weight column), while the
   large station and the weight metric take their own correct plans.

The script is state-robust: it never hard-codes caliber version numbers or
cumulative counters, but takes baselines and compares relative to them, so it
can run repeatedly against the same service.

Uses only the Python standard library.

Usage:
    python scripts/selftest.py [base_url]
"""
from __future__ import annotations

import json
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
SMALL = "SML"      # canonical small station (3 pieces / 7.750 kg)
TINY = "TINY"      # micro station (2 pieces / 11.000 kg)
BIG = "BIG"        # large hub station (10_000 pieces)
ORIG = "SHA"       # original sample site (4 pieces / 51.500 kg)
STMT = "report_daily"
PASS = 0
FAIL = 0


def call(method: str, path: str, body: dict | None = None, timeout: float = 40):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode())


def check(name: str, ok: bool, detail: str = "") -> None:
    global PASS, FAIL
    if ok:
        PASS += 1
        print(f"  [PASS] {name}")
    else:
        FAIL += 1
        print(f"  [FAIL] {name} {detail}")


def get(path: str):
    return call("GET", path)


def pool_snapshot() -> dict:
    _, snap = get("/debug/pool")
    return snap


def conn_index(snap: dict) -> dict:
    return {c["conn_no"]: c for c in snap["idle_connections"]}


def current_caliber() -> dict:
    return get("/calibers/current")[1]


def set_metric(metric: str) -> dict:
    """Publish (toggling as needed) until the current caliber uses ``metric``."""
    cur = current_caliber()
    if cur["metric"] == metric:
        return cur
    # Toggle via empty body; the seeded toggle maps the two metrics onto each
    # other, so at most one publish is needed from either metric.
    _, pub = call("POST", "/calibers/publish", {})
    assert pub["metric"] == metric, f"expected {metric}, got {pub}"
    return pub


def site_rows(site: str) -> list[dict]:
    _, rows = get(f"/waybills?site_code={site}")
    return rows


def expected(site: str) -> tuple[int, float]:
    rows = site_rows(site)
    return len(rows), round(sum(float(w["weight_kg"]) for w in rows), 3)


def wait_healthy() -> None:
    for _ in range(60):
        try:
            status, _ = get("/health")
            if status == 200:
                return
        except Exception:
            pass
        time.sleep(0.5)
    raise RuntimeError("API did not become healthy")


REPORT_KEYS = {
    "site_code", "report_value", "caliber", "connection",
    "prepared_statement_reused", "prepares_on_connection",
    "executions_on_connection", "queued", "delay_ms",
}


def main() -> int:
    print(f"== self-test against {BASE} ==")
    wait_healthy()

    # ------------------------------------------------------------ data sample
    print("[1] updated mixed large/small sample and report values")
    _, all_wb = get("/waybills")
    check("full sample has the original 9 + new mixed stations (>= 10014 rows)",
          len(all_wb) >= 10014, f"rows={len(all_wb)}")

    sml_rows = site_rows(SMALL)
    check("SML is a small station with exactly 3 waybills",
          len(sml_rows) == 3, str(len(sml_rows)))
    check("SML known weight total is 7.750",
          round(sum(float(w["weight_kg"]) for w in sml_rows), 3) == 7.750)
    tiny_pieces, tiny_weight = expected(TINY)
    check("TINY has 2 pieces / 11.000 kg",
          tiny_pieces == 2 and tiny_weight == 11.0, f"{tiny_pieces}/{tiny_weight}")
    sha_pieces, sha_weight = expected(ORIG)
    check("original SHA sample unchanged (4 pieces / 51.500 kg)",
          sha_pieces == 4 and sha_weight == 51.5, f"{sha_pieces}/{sha_weight}")
    big_pieces, big_weight = expected(BIG)
    check("BIG is the large hub with 10000 waybills",
          big_pieces == 10000, f"pieces={big_pieces}")

    piece = set_metric("piece_count")
    print(f"    current piece caliber: v{piece['version']}")
    st, r = get(f"/reports/daily?site_code={SMALL}")
    check("piece report on SML returns 3",
          st == 200 and r["report_value"] == "3"
          and r["caliber"]["metric"] == "piece_count", f"{st} {r}")
    check("report response keeps the original field set",
          set(r.keys()) == REPORT_KEYS, str(sorted(r.keys())))
    st, rsha = get(f"/reports/daily?site_code={ORIG}")
    check("piece report on SHA returns 4",
          st == 200 and rsha["report_value"] == str(sha_pieces), f"{rsha}")

    weight = set_metric("total_weight_kg")
    print(f"    current weight caliber: v{weight['version']}")
    st, rw = get(f"/reports/daily?site_code={SMALL}")
    check("weight report on SML returns 7.750",
          st == 200 and rw["caliber"]["metric"] == "total_weight_kg"
          and float(rw["report_value"]) == 7.75, f"{st} {rw}")
    st, rsha_w = get(f"/reports/daily?site_code={ORIG}")
    check("weight report on SHA returns 51.500",
          st == 200 and float(rsha_w["report_value"]) == sha_weight, f"{rsha_w}")
    st, rb = get(f"/reports/daily?site_code={BIG}")
    check("weight report on BIG equals sum of seeded weights",
          st == 200 and rb["caliber"]["metric"] == "total_weight_kg"
          and abs(float(rb["report_value"]) - big_weight) < 1e-6,
          f"api={rb['report_value']} expected={big_weight}")
    st, rp_big = get(f"/reports/daily?site_code={BIG}")
    # switch back to piece for the burst tests
    set_metric("piece_count")
    st, rp_big2 = get(f"/reports/daily?site_code={BIG}")
    check("piece report on BIG returns 10000",
          st == 200 and rp_big2["report_value"] == "10000", f"{rp_big2}")

    # ----------------- same physical connection across version switches ----
    print("[2] one PREPARE per physical connection; reuse across caliber/version")
    # Two bursts under two metrics; sequential requests round-robin the (up to
    # two) idle connections, so group observations by backend_pid.
    piece_burst = [get(f"/reports/daily?site_code={SMALL}")[1] for _ in range(6)]
    switched = call("POST", "/calibers/publish", {})[1]
    print(f"    switched to v{switched['version']} ({switched['metric']})")
    weight_burst = [get(f"/reports/daily?site_code={SMALL}")[1] for _ in range(6)]
    check("switch published a new weight version",
          switched["metric"] == "total_weight_kg", str(switched))
    check("all burst responses are 200-shaped with the stable connection field",
          all("connection" in q and q["connection"]["backend_pid"] for q in
              piece_burst + weight_burst))

    by_pid: dict[int, dict] = {}
    for q in piece_burst + weight_burst:
        pid = q["connection"]["backend_pid"]
        by_pid.setdefault(pid, {"prepares": set(), "piece_reused": [],
                                "weight_reused": [], "conns": set()})
        entry = by_pid[pid]
        entry["prepares"].add(q["prepares_on_connection"])
        entry["conns"].add(q["connection"]["conn_no"])
        if q["caliber"]["metric"] == "piece_count":
            entry["piece_reused"].append(q["prepared_statement_reused"])
        else:
            entry["weight_reused"].append(q["prepared_statement_reused"])

    check("bursts touched at least one physical connection", len(by_pid) >= 1,
          str(list(by_pid)))
    for pid, e in by_pid.items():
        check(f"pid={pid}: prepare counter never changes across version switch "
              f"(observed {sorted(e['prepares'])})",
              e["prepares"] == {1}, str(e))
        check(f"pid={pid}: every post-switch (weight) execution reuses the stmt",
              len(e["weight_reused"]) >= 1 and all(e["weight_reused"]), str(e))
        check(f"pid={pid}: within piece burst at most one cold PREPARE (reused=false)",
              sum(1 for x in e["piece_reused"] if not x) <= 1, str(e["piece_reused"]))
        check(f"pid={pid}: one logical conn_no maps to the pid",
              len(e["conns"]) == 1, str(e["conns"]))

    pool = pool_snapshot()
    idx = conn_index(pool)
    check("pool size is 2", pool["size"] == 2, str(pool))
    check("every live connection reports the stable statement name",
          all(c["report_statement"] == STMT for c in pool["idle_connections"]), str(pool))
    check("server-side pg_prepared_statements: each connection holds exactly "
          "the one stable report_daily statement",
          all(c["server_prepared_statements"] == [STMT] for c in pool["idle_connections"]),
          str([c["server_prepared_statements"] for c in pool["idle_connections"]]))
    check("each physical connection has prepared exactly once (prepares=1)",
          all(c["prepares"] == 1 for c in pool["idle_connections"]), str(pool))

    # ----------------- old version running; new version on the other conn ---
    print("[3] old version running on one connection; new version takes the other")
    piece = set_metric("piece_count")
    # Concurrently warm BOTH physical connections under the old caliber so
    # each one has already prepared report_daily before the switch scenario.
    # The small delay keeps both requests in flight long enough to overlap
    # (instant zero-delay calls can be serialized by client thread startup).
    with ThreadPoolExecutor(max_workers=2) as warm_ex:
        warm_rs = list(warm_ex.map(
            lambda _: get(f"/reports/daily?site_code={SMALL}&delay_ms=300"), range(2)))
    warm_qs = [q for _, q in warm_rs]
    check("concurrent warm-up uses two DISTINCT physical connections",
          all(s == 200 for s, _ in warm_rs)
          and len({q["connection"]["backend_pid"] for q in warm_qs}) == 2,
          str([(s, q.get("connection")) for s, q in warm_rs]))
    check("both warmed connections prepared the stable statement exactly once",
          all(q["prepares_on_connection"] == 1 for q in warm_qs), str(warm_qs))
    admitted_v = current_caliber()["version"]
    with ThreadPoolExecutor(max_workers=1) as ex:
        fut_old = ex.submit(
            call, "GET", f"/reports/daily?site_code={SMALL}&delay_ms=2500", timeout=40
        )
        time.sleep(0.8)  # old-caliber query now occupies one connection
        busy = pool_snapshot()
        check("one connection checked out while old query runs",
              busy["checked_out"] == 1, str(busy))

        status, new_cal = call("POST", "/calibers/publish", {})
        check("new caliber published (weight)",
              status == 200 and new_cal["metric"] == "total_weight_kg"
              and new_cal["version"] == admitted_v + 1, f"{status} {new_cal}")

        status, new_q = get(f"/reports/daily?site_code={SMALL}")
        old_status, old_q = fut_old.result()
        check("new-caliber query succeeds while old one is still running",
              status == 200, str(new_q))
        check("new query uses the new caliber (weight)",
              new_q["caliber"]["version"] == new_cal["version"]
              and new_q["caliber"]["metric"] == "total_weight_kg", str(new_q["caliber"]))
        check("new query value equals SML weight 7.750",
              float(new_q["report_value"]) == 7.75, str(new_q["report_value"]))
        check("old and new queries run on DIFFERENT physical connections",
              old_q["connection"]["backend_pid"] != new_q["connection"]["backend_pid"],
              f"{old_q['connection']} vs {new_q['connection']}")
        check("both queries reuse the already-prepared stable statement "
              "across the caliber switch (prepares stays 1 on each conn)",
              old_q["prepared_statement_reused"] is True
              and new_q["prepared_statement_reused"] is True
              and old_q["prepares_on_connection"] == 1
              and new_q["prepares_on_connection"] == 1,
              f"old reused={old_q['prepared_statement_reused']} prep={old_q['prepares_on_connection']}; "
              f"new reused={new_q['prepared_statement_reused']} prep={new_q['prepares_on_connection']}")
        check("running old query kept its ADMITTED caliber",
              old_status == 200 and old_q["caliber"]["version"] == admitted_v
              and old_q["caliber"]["metric"] == "piece_count",
              f"{old_status} {old_q['caliber']}")
        check("old piece query on SML still returns 3",
              old_q["report_value"] == "3", old_q["report_value"])

    # ----------------------------- queue + switch while waiting -------------
    print("[4] queued query keeps admission-time caliber after a switch")
    weight = set_metric("total_weight_kg")
    admitted = current_caliber()
    with ThreadPoolExecutor(max_workers=3) as ex:
        busy_futs = [
            ex.submit(call, "GET",
                      f"/reports/daily?site_code={ORIG}&delay_ms=3000", timeout=50)
            for _ in range(2)
        ]
        time.sleep(0.8)
        full = pool_snapshot()
        check("both connections busy (third query will queue)",
              full["checked_out"] == 2 and full["opened"] == 2, str(full))

        # Admission happens here: snapshot is taken before waiting for a slot.
        queued_fut = ex.submit(
            call, "GET", f"/reports/daily?site_code={ORIG}&delay_ms=0", timeout=50
        )
        time.sleep(0.5)
        waiting = pool_snapshot()
        check("third query is queued (waiters >= 1)", waiting["waiters"] >= 1,
              str(waiting))

        status, switched = call("POST", "/calibers/publish", {})
        check("new caliber published while query waits",
              status == 200 and switched["version"] == admitted["version"] + 1
              and switched["metric"] == "piece_count", str(switched))

        q_status, queued = queued_fut.result()
        for f in busy_futs:
            f.result()
        check("queued query returns 200", q_status == 200, str(queued))
        check("queued query executed under its ADMITTED caliber, not the new one",
              queued["caliber"]["version"] == admitted["version"]
              and queued["caliber"]["metric"] == "total_weight_kg",
              f"admitted=v{admitted['version']} got={queued['caliber']}")
        check("queued SHA weight value is 51.500",
              float(queued["report_value"]) == 51.5, queued["report_value"])
        _, after_q = get(f"/reports/daily?site_code={ORIG}")
        check("subsequent query uses the new current caliber (piece)",
              after_q["caliber"]["version"] == switched["version"]
              and after_q["caliber"]["metric"] == "piece_count"
              and after_q["report_value"] == "4", str(after_q["caliber"]))

    # ----------------- switch caliber: no replace, no re-prepare ------------
    print("[5] switching caliber keeps reusing the single prepared statement")
    piece = set_metric("piece_count")
    base = conn_index(pool_snapshot())
    weight_pub = call("POST", "/calibers/publish", {})[1]
    _, switched_q = get(f"/reports/daily?site_code={SMALL}")
    check("first query after switch REUSES (no re-PREPARE)",
          switched_q["prepared_statement_reused"] is True
          and switched_q["caliber"]["version"] == weight_pub["version"]
          and switched_q["prepares_on_connection"] == 1,
          str(switched_q))
    revisit = [get(f"/reports/daily?site_code={SMALL}")[1] for _ in range(4)]
    check("all revisits reuse the stable statement",
          all(q["prepared_statement_reused"] for q in revisit),
          str([q["prepared_statement_reused"] for q in revisit]))
    final = conn_index(pool_snapshot())
    check("no connection's prepare counter moved across the switch",
          all(final[no]["prepares"] == base[no]["prepares"] for no in final),
          f"base={base} final={final}")
    check("each connection still caches only report_daily",
          all(c["report_statement"] == STMT for c in final.values()), str(final))
    check("server-side: only the stable report statement exists per connection",
          all(c["server_prepared_statements"] == [STMT]
              for c in pool_snapshot()["idle_connections"]),
          str([c["server_prepared_statements"]
               for c in pool_snapshot()["idle_connections"]]))

    # ----------------------------------------------------------- error recovery
    print("[6] failing query returns error and pool slot is recovered")
    set_metric("piece_count")  # deterministic SML value ("3") for recovery checks
    before_fail = pool_snapshot()
    before_idx = conn_index(before_fail)
    status, err = get("/reports/daily?site_code=SML&fail=true")
    check("failing query returns HTTP 500 with error detail",
          status == 500 and "query execution error" in err["detail"], f"{status} {err}")
    time.sleep(0.5)
    recovered_pool = pool_snapshot()
    rec_idx = conn_index(recovered_pool)
    check("pool keeps 2 usable slots after the error",
          recovered_pool["opened"] == 2
          and recovered_pool["checked_out"] == 0
          and recovered_pool["waiters"] == 0, str(recovered_pool))
    # The broken physical backend is replaced under the same logical conn_no;
    # its backend_pid changes while the healthy connection's pid stays.
    replaced_nos = [
        no for no, c in rec_idx.items()
        if before_idx.get(no, {}).get("backend_pid") != c["backend_pid"]
    ]
    check("exactly one physical connection was replaced after the error",
          len(replaced_nos) == 1, f"before={before_idx} after={rec_idx}")
    replaced_no = replaced_nos[0] if replaced_nos else None

    status, recovered = get(f"/reports/daily?site_code={SMALL}")
    check("query after the failure works normally (SML piece = 3)",
          status == 200 and recovered["report_value"] == "3", f"{status} {recovered}")
    post_recovery = [recovered] + [
        get(f"/reports/daily?site_code={SMALL}")[1] for _ in range(4)
    ]
    check("all post-recovery queries return value 3 and prepare count 1/conn",
          all(q["report_value"] == "3" and q["prepares_on_connection"] == 1
              for q in post_recovery), str(post_recovery))
    if replaced_no is not None:
        rep_responses = [q for q in post_recovery
                         if q["connection"]["conn_no"] == replaced_no]
        check("the replacement physical connection PREPAREs once on its first "
              "report (reused=false) and reuses afterwards",
              len(rep_responses) >= 1
              and any(q["prepared_statement_reused"] is False for q in rep_responses)
              and all(q["prepares_on_connection"] == 1 for q in rep_responses),
              str([(q["connection"]["backend_pid"], q["prepared_statement_reused"],
                    q["prepares_on_connection"]) for q in rep_responses]))
    final_rec = pool_snapshot()
    check("after recovery traffic every connection holds exactly report_daily "
          "with prepares=1 (server-side truth)",
          all(c["server_prepared_statements"] == [STMT]
              and c["report_statement"] == STMT and c["prepares"] == 1
              for c in final_rec["idle_connections"]), str(final_rec))
    with ThreadPoolExecutor(max_workers=2) as ex:
        rs = list(ex.map(
            lambda _: get(f"/reports/daily?site_code={ORIG}&delay_ms=500"), range(2)))
    check("two concurrent queries both succeed after recovery",
          all(s == 200 for s, _ in rs), str([s for s, _ in rs]))
    check("pool still reports exactly 2 connections",
          pool_snapshot()["opened"] == 2)

    # --------------------------------------------- real execution plans ------
    print("[7] actual EXPLAIN plans for large/small stations and both metrics")
    before_explain = pool_snapshot()

    st, ex_sml_piece = call("GET", f"/debug/explain?site_code={SMALL}&metric=piece_count")
    plan_sml_piece = "\n".join(ex_sml_piece.get("plan", []))
    print("    --- SML piece plan ---")
    for line in ex_sml_piece.get("plan", []):
        print("    |", line)
    check("explain endpoint for SML piece is 200", st == 200, f"{st} {ex_sml_piece}")
    check("SML piece plan uses Index Only Scan on idx_waybills_site",
          "Index Only Scan using idx_waybills_site" in plan_sml_piece, plan_sml_piece)
    check("SML piece plan has NO Seq Scan", "Seq Scan" not in plan_sml_piece, plan_sml_piece)
    check("SML piece index condition targets SML",
          "site_code = 'SML'" in plan_sml_piece, plan_sml_piece)
    check("SML piece plan never references weight_kg",
          "weight_kg" not in plan_sml_piece, plan_sml_piece)
    check("explain reused the stable prepared statement",
          ex_sml_piece.get("server_prepared_statements") == [STMT], str(ex_sml_piece))

    st, ex_tiny_piece = call("GET", f"/debug/explain?site_code={TINY}&metric=piece_count")
    plan_tiny_piece = "\n".join(ex_tiny_piece.get("plan", []))
    check("TINY piece plan also uses Index Only Scan on idx_waybills_site",
          st == 200
          and "Index Only Scan using idx_waybills_site" in plan_tiny_piece
          and "Seq Scan" not in plan_tiny_piece, plan_tiny_piece)

    st, ex_sml_weight = call("GET", f"/debug/explain?site_code={SMALL}&metric=total_weight_kg")
    plan_sml_weight = "\n".join(ex_sml_weight.get("plan", []))
    print("    --- SML weight plan ---")
    for line in ex_sml_weight.get("plan", []):
        print("    |", line)
    check("SML weight plan uses Index Scan on idx_waybills_site and sums weight_kg",
          st == 200
          and "Index Scan using idx_waybills_site" in plan_sml_weight
          and "sum(weight_kg)" in plan_sml_weight
          and "Seq Scan" not in plan_sml_weight, plan_sml_weight)

    st, ex_big_piece = call("GET", f"/debug/explain?site_code={BIG}&metric=piece_count")
    plan_big_piece = "\n".join(ex_big_piece.get("plan", []))
    print("    --- BIG piece plan (large station; planner choice recorded) ---")
    for line in ex_big_piece.get("plan", [])[:10]:
        print("    |", line)
    check("BIG piece explain is 200 and returns a non-empty plan",
          st == 200 and bool(ex_big_piece.get("plan")), f"{st} {ex_big_piece}")
    check("BIG piece plan scans waybills via a valid access path",
          "waybills" in plan_big_piece
          and ("idx_waybills_site" in plan_big_piece or "Seq Scan on public.waybills" in plan_big_piece),
          plan_big_piece)

    after_explain = pool_snapshot()
    bi, ai = conn_index(before_explain), conn_index(after_explain)
    check("EXPLAIN probes did not issue extra PREPAREs",
          all(ai[no]["prepares"] == bi[no]["prepares"] for no in ai),
          f"before={bi} after={ai}")

    print(f"\n== result: {PASS} passed, {FAIL} failed ==")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
