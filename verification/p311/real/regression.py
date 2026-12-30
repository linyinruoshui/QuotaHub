"""Keep same-batch order and committed FLUSH boundaries under real contention."""
from instance import require
from lab import MissedWindow, details, wait
from dual import NODES

ORDER_SQL = """SELECT e.seq,e.turn_no,e.process_id,e.epoch,e.event_name,e.job_id,
  e.created_at,j.kind,j.eligible_at FROM sc_event e JOIN sc_job j USING(job_id)
WHERE j.batch_id=? AND e.event_name IN ('ENQUEUED','CLAIMED') ORDER BY e.seq"""


def fairness(s, mode):
    opts = [*NODES, "--simcompare.scheduler.active-jobs=1"]
    a = s.node(options=opts)
    b = s.node("B", opts) if mode == "expired" else a
    item = a.item()
    batch = a.submit(item, dict(item, experimentId="older"))
    source, older = [r["jobId"] for r in a.jobs(batch)]
    if mode == "ready":
        a.cut("wait", "START_SCORE", job=source)
    else:
        a.cut("wait", "START_READ", job=older)
    a.cmd("ON CLAIM")
    a.hit("wait")
    a.cmd("OFF CLAIM")
    sid = a.job(source)["snapshotId"]
    require(sid, "missing source")
    gate = "wait"
    if mode in ("retry", "future"):
        a.cmd("IO 3" if mode == "future" else "IO 1")
        for step in range(2 if mode == "future" else 1):
            next_gate = "retry" + str(step)
            if mode == "future":
                a.cut(next_gate, "START_READ", job=older)
            a.go(gate)
            wait(lambda: s.job(older), lambda r: r["state"] == "RETRY_WAIT", label="retry persisted")
            if mode == "future":
                a.cmd("ON CLAIM")
                a.hit(next_gate)
                a.cmd("OFF CLAIM")
                gate = next_gate
        if mode == "retry":
            wait(lambda: s.job(older), lambda r: r["observed"] >= r["eligible_at"], label="retry due")
    ids = []
    for i in range(16):
        view = a.http("POST", f"/snapshots/{sid}/reports", {"tolerance": f"0.{300+i}"}, f"score-{i}", expected=202)
        ids.append(view["reportId"])
    require(len(set(ids)) == 16, "distinct new work")
    if mode == "expired":
        a.cmd("OFF PULSE")
        wait(lambda: s.job(older), lambda r: int(r["expired_us"]) >= 0, label="expired owner")
    if mode == "ready":
        a.go(gate)
    if mode == "future":
        a.cut("younger", "START_RESTORE")
        a.go(gate)
        a.seen("RETIRE", older, count=3)
    state = s.job(older, "before-claim")
    require(state["state"] == {"ready": "READY", "expired": "RUNNING"}.get(mode, "RETRY_WAIT"), "setup")
    if mode == "future" and state["observed"] >= state["eligible_at"]:
        raise MissedWindow("no remaining backoff before opening claims")
    if mode == "retry":
        require(state["observed"] >= state["eligible_at"], "premature retry")
    b.cmd("ON CLAIM")
    if mode == "future":
        b.hit("younger")
        wait(lambda: s.job(older), lambda r: r["observed"] >= r["eligible_at"], label="original retry due")
        b.go("younger")
    b.finish(older)
    for rid in ids:
        wait(lambda: b.http("GET", "/reports/" + rid), lambda r: r["status"] == "SUCCEEDED", label=rid)
    if mode == "expired":
        a.go(gate)
        a.seen("RECLAIM", older)
    timeline = s.query("order", ORDER_SQL, batch)
    claims = [r for r in timeline if r["event_name"] == "CLAIMED"]
    entered = [r for r in timeline if r["event_name"] == "ENQUEUED"]
    require(len(entered) == 18 and entered[1]["job_id"] == older, "original arrival order")
    last = [r for r in claims if r["job_id"] == older][-1]
    younger = [r for r in claims if r["kind"] == "RESCORE"]
    overtakes = [r for r in younger if int(r["turn_no"]) < int(last["turn_no"])]
    require(last["epoch"] == {"ready": "1", "future": "4"}.get(mode, "2") and last["process_id"] == b.owner,
            "unexpected owner or epoch")
    require(len(overtakes) == int(mode == "future") and last["created_at"] >= state["eligible_at"],
            "older job skipped or started before eligible")
    if overtakes:
        require(overtakes[0]["created_at"] < state["eligible_at"], "already due")
    require([r["job_id"] for r in younger] == [r["job_id"] for r in entered[2:]], "rescore FIFO")
    return dict(mode=mode, job=older, at_open=state, claims=claims, overtakes=len(overtakes), reports=ids)


def pressure(a, bad, label):
    a.cut(label, "START_READ")
    first = a.jobs(a.submit(bad, key=label + "-running"))[0]["jobId"]
    a.hit(label)
    second = a.jobs(a.submit(bad, key=label + "-queued"))[0]["jobId"]
    a.seen("DB_ACCEPTED", second, "READ")
    pool = a.pool("io")
    require(pool["active"] == pool["queued"] == pool["size"] == 1 and not a.journal("START", second),
            "missing I/O pressure")
    a.s.mark("pressure", label_id=label, running=first, queued=second, pool=pool)
    return first, second


def flush(s, mode):
    delay = 5500 if mode == "takeover" else 1400
    a = s.node(options=[*NODES, "--simcompare.pool.specs.io.core=1", "--simcompare.pool.specs.io.max=1",
                        "--simcompare.pool.specs.io.queue-capacity=1", "--simcompare.scheduler.attempts=2",
                        f"--simcompare.scheduler.retry-base={delay}ms", f"--simcompare.scheduler.retry-cap={delay}ms"])
    b = s.node("B", [*NODES, "--simcompare.scheduler.attempts=2"]) if mode == "takeover" else a
    jid = a.jobs(a.submit(a.item(frames=2)))[0]["jobId"]
    bad = a.item(invalid=True)
    for slot in (0, 1):
        a.cut("part" + str(slot), "START_ALIGN", job=jid, slot=slot)
    if mode == "rollback":
        a.cut("rollback", "PART_TX", job=jid, kind="ERROR")
    elif mode == "lost":
        a.cut("ack", "ACK_FLUSH", job=jid, kind="LOST")
    a.cmd("ON CLAIM")
    a.hit("part0")
    a.hit("part1")
    for i in range(2 if mode == "two" else 1):
        tag = f"load{i}"
        faults = pressure(a, bad, tag)
        if mode == "rollback":
            a.cmd("OFF CLAIM")
        a.go("part" + str(i))
        a.seen("DB_REJECTED", jid, "FLUSH", i + 1)
        rejected = [r for r in s.attempts(jid, tag) if r["stage"] == "FLUSH"][-1]
        require(rejected["state"] == "REJECTED" and rejected["kind"] == "SATURATED"
                and rejected["accepted_at"] == rejected["started_at"] == "NULL", "false rejection")
        if mode == "takeover":
            a.stop(crash=True)
            b.cmd("ON CLAIM")
            b.seen("PERSISTED_WAIT", jid, "FLUSH")
        else:
            a.go(tag)
        for fault in faults:
            b.finish(fault, "ALIGN_ERROR")
        if mode in ("lost", "rollback"):
            confirmation = a.seen("CONFIRMED", jid, "FLUSH")
            require(details(confirmation["detail"])["winner"] == ("true" if mode == "lost" else "false"),
                    "wrong commit outcome")
            if mode == "lost":
                a.hit("ack")
                a.go("part1")
            else:
                a.seen("RETIRE", jid)
                parts = s.query("rolled-back", "SELECT * FROM sc_shard WHERE job_id=?", jid)
                require(all(r["winner"] == "NULL" for r in parts), "rolled back part visible")
                a.go("part1")
                a.seen("RECLAIM", jid)
                a.cmd("ON CLAIM")
        if mode == "two":
            a.seen("DB_OK", jid, "FLUSH", i + 1)
    b.finish(jid)
    tickets = [r for r in s.attempts(jid, "groups") if r["stage"] == "FLUSH"]
    submitted = {r["ticket"]: int(details(r["detail"])["refusals"])
                 for n in s.nodes for r in n.journal("RESERVE", jid, "FLUSH")}
    previous = [submitted[r["ticket_id"]] for r in tickets]
    states = [r["state"] for r in tickets]
    require([int(r["attempt_no"]) for r in tickets] == list(range(1, len(tickets)+1)), "attempt order")
    if mode == "two":
        require(states == ["REJECTED", "OK", "REJECTED", "OK"] and previous == [0, 1, 0, 1], "group reset")
    elif mode == "lost":
        require(states == ["REJECTED", "OK", "OK"] and previous == [0, 1, 0], "lost ack reset")
    elif mode == "rollback":
        require(states[:3] == ["REJECTED", "FAILED", "OK"] and previous[:3] == [0, 1, 1], "rollback budget")
    else:
        require(tickets[1]["epoch"] == "2" and tickets[1]["reserved_at"] >= tickets[0]["retry_at"]
                and states[:2] == ["REJECTED", "OK"] and previous[:2] == [0, 1], "takeover backoff")
    return dict(mode=mode, job=jid, attempts=tickets, refusals=previous, delay_ms=delay)
