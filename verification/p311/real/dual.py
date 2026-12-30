"""Independent Java processes compete and recover on one shared schema and object root."""
import json
from instance import require
from lab import events, together, wait
from windows import downloads

NODES = ["--sc.lease-ms=2600", "--sc.pulse-ms=450", "--sc.job-seconds=90"]
SELECTS = """SELECT t.processlist_id AS conn, e.count_star AS statements, UTC_TIMESTAMP(6) AS observed
FROM performance_schema.events_statements_summary_by_thread_by_event_name e
JOIN performance_schema.threads t ON e.thread_id=t.thread_id
WHERE t.processlist_db=? AND e.event_name='statement/sql/select' ORDER BY conn"""
CLAIMS = """SELECT seq, epoch, process_id, created_at, turn_no FROM sc_event
WHERE job_id=? AND event_name='CLAIMED' ORDER BY turn_no"""


def start_pair(s):
    return s.node("A", NODES), s.node("B", NODES)


def compete(s):
    a, b = start_pair(s)
    item = a.item()
    body = {"items": [item]}

    def submit(node):
        return node.http("POST", "/batches", body, "race", expected=(200, 202))["batchId"]

    left, right = together(lambda: submit(a), lambda: submit(b))
    require(left == right == b.submit(item, key="race", expected=200), "split idempotency")
    jid = b.jobs(right)[0]["jobId"]
    for n in a, b:
        n.cut("owned", "START_READ", job=jid)
    before = s.db.query(SELECTS, params=(s.name,))
    together(lambda: a.cmd("ON CLAIM"), lambda: b.cmd("ON CLAIM"))
    held = wait(lambda: s.job(jid, "race"), lambda r: r["state"] == "RUNNING", label="winner")
    winner, = [n for n in (a, b) if n.owner == held["lease_owner"]]
    winner.hit("owned")
    counts = {r["conn"]: int(r["statements"]) for r in before}

    def competing(rows):
        current = {r["conn"]: int(r["statements"]) for r in rows}
        return all(current.get(n.scheduler_id, 0) > counts[n.scheduler_id] + 2 for n in (a, b))

    after = wait(lambda: s.db.query(SELECTS, params=(s.name,)), competing, label="both schedulers polling")
    s.mark("contenders", query=SELECTS, before=before, after=after, schedulers=[a.scheduler_id, b.scheduler_id])
    s.snapshot("contended", ("job", "request", "event", "attempt"))
    winner.go("owned")
    result = a.finish(jid)
    require(result == b.job(jid), "inconsistent job")
    claim, = s.query("winner", CLAIMS, jid)
    require(claim["epoch"] == "1" and claim["process_id"] == winner.owner, "winner")
    require(sum(len(n.journal("CLAIM", jid)) for n in (a, b)) == 1, "concurrent holders")
    requests = [json.loads(line) for n in (a, b) for line in (n.home / "http.jsonl").read_text().splitlines()
                if json.loads(line)["key"] == "race"]
    require(sorted(r["status"] for r in requests) == [200, 200, 202], "duplicate creation")
    downloads(b, result)
    return dict(job=jid, batch=left, winner=winner.owner, claim=claim)


def recovered(s, a, b, jid, previous):
    b.hit("acquired")
    new = s.job(jid, "replacement-lease")
    claims = s.query("handover", CLAIMS, jid)
    require([r["process_id"] for r in claims] == [a.owner, b.owner] and
            [r["epoch"] for r in claims] == ["1", "2"], "epoch owners")
    require(previous["lease_until"] <= claims[-1]["created_at"] < previous["deadline_at"], "early or late takeover")
    require(new["epoch"] == "2" and new["recoveries"] == "1" and new["lease_owner"] == b.owner
            and new["lease_until"] <= new["deadline_at"] == previous["deadline_at"], "takeover fence")
    b.go("acquired")
    result = b.finish(jid)
    require(s.job(jid)["epoch"] == "2", "third claim")
    downloads(b, result)
    return claims


def handover(s, mode):
    a, b = start_pair(s)
    batch = a.submit(a.item())
    jid = b.jobs(batch)[0]["jobId"]
    if mode == "crash":
        a.cut("lock", "START_ALIGN", job=jid, slot="1,2", count=2)
    else:
        a.cut("lock", "WRITTEN_REPORT" if mode == "late" else "START_READ", job=jid)
    b.cut("acquired", "CLAIMED", job=jid)
    a.cmd("ON CLAIM")
    a.hit("lock", count=2 if mode == "crash" else 1)
    if mode == "crash":
        a.seen("DB_OK", jid, "FLUSH")
    a.cmd("OFF CLAIM")
    if mode != "outage":
        a.cmd("OFF PULSE")
    require(a.cmd("RENEW " + jid) == "matched=true", "not live before fault")
    initial = s.snapshot("before", ("job", "shard", "report", "attempt", "event"))
    live = s.job(jid, "live")
    require(live["epoch"] == "1" and live["lease_owner"] == a.owner and int(live["expired_us"]) < 0, "old lease")
    if mode == "crash":
        a.stop(crash=True)
    if mode == "outage":
        server = s.db
        old_pid = server.process.pid
        server.stop()
        try:
            b.cmd("ON CLAIM")
            a.seen("PULSE_DB_ERROR", jid)
            b.seen("CLAIM_DB_ERROR")
            b.cmd("OFF CLAIM")
            a.cmd("OFF PULSE")
        finally:
            server.start()
        for node in (a, b):
            wait(lambda: node.cmd("DB_READY"), lambda r: r == "READY 3 " + server.uuid,
                 label="three recovered pools", timeout=35, interval=.1)
            node.connections()
        stalled = s.job(jid, "reconnected")
        require(stalled["epoch"] == "1" and int(stalled["expired_us"]) >= 0, "outage did not span expiry")
        require(a.cmd("RENEW " + jid) == "matched=false", "old lease revived")
        s.mark("restart", old_pid=old_pid, new_pid=server.process.pid, uuid=server.uuid, after=stalled)
    b.cmd("ON CLAIM")
    if mode != "outage":
        still = s.job(jid, "protected")
        require(int(still["expired_us"]) < 0 and still["lease_owner"] == a.owner, "live preemption")
        wait(lambda: s.job(jid, "recovery"), lambda r: r["epoch"] == "2", label="takeover")
    claims = recovered(s, a, b, jid, live)
    won = s.snapshot("winner", ("job", "shard", "report", "snapshot", "attempt", "event"))
    old = [r for r in won["attempt"] if r["epoch"] == "1" and r["state"] == "ABANDONED"]
    require(old and won["report"][0]["status"] == "SUCCEEDED" and
            "/e2/" in won["report"][0]["object_key"], "lost owner still published")
    if mode == "crash":
        committed, = [r for r in initial["shard"] if r["winner"] != "NULL"]
        require(committed["slot_no"] == "0" and committed == won["shard"][0], "confirmed part replaced")
        require(sorted(r["slot"] for r in b.journal("START", jid, "ALIGN")) == ["1", "2"]
                and len(b.journal("DB_OK", jid, "RESTORE_PARTS")) == 1, "part was recomputed")
        require(sorted(r["slot_no"] for r in old) == ["1", "2"], "crashed tickets not fenced")
    else:
        require(a.cmd("RENEW " + jid) == "matched=false", "stale renewal")
        require(a.cmd("FAIL " + jid) == "STALE matched=0", "late failure")
        a.go("lock")
        a.seen("RECLAIM", jid)
        if mode == "late":
            require(len(a.journal("CAS_MISS", jid, "REPORT")) == 1, "late publish not fenced")
            require(not a.journal("DB_OK", jid, "REPORT"), "old publish succeeded")
            unreferenced = [key for key in initial["files"] if "/report/" in key and "/e1/" in key]
            require(len(unreferenced) == 4 and initial["report"][0]["winner"] == "NULL", "candidate visibility")
            s.mark("unreferenced", files=unreferenced, published_key=won["report"][0]["object_key"])
        after = s.snapshot("after", ("job", "shard", "report", "snapshot", "attempt", "event"))
        require(all(after[k] == won[k] for k in won if k != "clock"), "winner changed on late return")
    return dict(mode=mode, job=jid, claims=claims, initial=live, abandoned=[r["ticket_id"] for r in old],
                report=won["report"][0]["object_key"])
