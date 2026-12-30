"""Application-level interleavings. All controlled pauses are outside transactions."""
from datetime import datetime, timezone
import time

from instance import digest, require, save
from lab import MissedWindow, details, events, tree, wait

R1 = {"SELECTED": "GROWTH_SELECTED_ALIGN", "AFTER_RESERVE": "SUBMITTED_ALIGN",
      "PRE_EXECUTE": "PRE_EXECUTE_ALIGN", "MAX_ONLY": None, "SATURATED": None,
      "TIMER_AFTER_DEFER": "PRE_EXECUTE_ALIGN"}
R2 = {"default": (15000, 4000), "twopulse": (15000, 1900), "short": (2600, 450), "normal": (15000, 1900)}
SNAP = ("aligned.csv", "manifest.properties")
REPORT = ("channels.csv", "issues.csv", "report.properties", "summary.csv")


def downloads(a, result, again=False):
    s = a.s
    sid, rid = result["snapshotId"], result["reportId"]
    folder = s.folder / "downloads" / rid
    folder.mkdir(parents=True)
    received = {}
    for group, key, names in (("snapshots", sid, SNAP), ("reports", rid, REPORT)):
        table = group[:-1]
        row, = s.query("download", f"SELECT * FROM sc_{table} WHERE {table}_id=?", key)
        require(row["winner"] != "NULL", "unconfirmed pointer")
        for name in names:
            data = a.http("GET", f"/{group}/{key}/files/{name}")
            require(data == (s.storage / row["object_key"] / name).read_bytes(), "wrong published bytes")
            (folder / name).write_bytes(data)
            received[name] = digest(data)
    window = a.http("GET", f"/snapshots/{sid}/replay?channel=A&frame=1&radius=1")
    (folder / "window.csv").write_bytes(window)
    aligned = (folder / "aligned.csv").read_bytes()
    require(window == aligned and aligned.splitlines()[1:] == [
        b"A,0,1,1,0,MATCHED", b"A,1,2,2.1,0.1,MATCHED", b"A,2,3,3.25,0.25,MATCHED"], "replay")
    over = 2 if again else 1
    summary = f"3,3,3,0,0,{over},1.000000,0.116667,0.25"
    require((folder / "summary.csv").read_text().splitlines()[1:] == [summary], "summary")
    require((folder / "channels.csv").read_text().splitlines()[1:] == ["A," + summary], "channel")
    issues = ["A,1,2,2.1,0.1,OVER", "A,2,3,3.25,0.25,OVER"]
    require((folder / "issues.csv").read_text().splitlines()[1:] == issues[-over:], "tolerance")
    s.mark("downloads", snapshot=sid, report=rid, over=over, hashes=received, window=digest(window))


def smoke(s):
    a = s.node(plain=True)
    item = a.item()
    batch = a.submit(item)
    require(a.submit(item, expected=200) == batch, "replay changed batch")
    conflict = a.http("POST", "/batches", {"items": [dict(item, tolerance="0.09")]}, "main", expected=409)
    require(conflict["code"] == "KEY_CONFLICT", "key collision")
    jid = a.jobs(batch)[0]["jobId"]
    result = a.finish(jid)
    require(result == a.jobs(batch)[0] and result["planned"] == result["merged"] == 3, "job view")
    sid = result["snapshotId"]
    for path in ["/batches/" + batch, "/jobs/" + jid, "/reports/" + result["reportId"],
                 "/snapshots/" + sid + "/files/aligned.csv"]:
        a.http("GET", path, who=None, expected=401)
        a.http("GET", path, who="B", expected=404)
    downloads(a, result)
    uri = f"/snapshots/{sid}/reports"
    body = {"tolerance": "0.09"}
    a.http("POST", uri, body, "again", who="B", expected=404)
    rid = a.http("POST", uri, body, "again", expected=202)["reportId"]
    require(rid != result["reportId"] and a.http("POST", uri, body, "again")["reportId"] == rid, "rescore")
    view = wait(lambda: a.http("GET", "/reports/" + rid), lambda r: r["status"] == "SUCCEEDED", label="rescore")
    require(view["snapshotId"] == sid and view["tolerance"] == "0.09", "source or rule changed")
    downloads(a, view, again=True)
    require(a.job(jid) == result, "rescore mutated original")
    return dict(batch=batch, job=jid, first=result["reportId"], rescore=rid)


def saturation(s, mode):
    phase = R1[mode]
    timer = mode in ("TIMER_AFTER_DEFER", "SATURATED")
    delay = {"TIMER_AFTER_DEFER": 600, "SATURATED": 150}.get(mode, 3000)
    opts = ["--simcompare.pool.specs.compute.core=1", "--simcompare.pool.specs.compute.max=1",
            "--simcompare.pool.specs.compute.queue-capacity=1", "--simcompare.scheduler.compute-global=3",
            "--simcompare.scheduler.compute-per-batch=3", "--simcompare.scheduler.attempts=2",
            f"--simcompare.scheduler.retry-base={delay}ms", f"--simcompare.scheduler.retry-cap={delay}ms"]
    a = s.node(options=opts, gated=bool(phase))
    jid = a.jobs(a.submit(a.item()))[0]["jobId"]
    a.cut("busy", "START_ALIGN", job=jid, slot=0)
    a.cut("queue", "PRE_EXECUTE_ALIGN", job=jid, slot=1)
    a.cut("denied", "REJECTED_ALIGN", job=jid, slot=2)
    a.cmd("ON CLAIM")
    a.hit("busy")
    a.hit("queue")
    a.go("queue")
    a.hit("denied")
    initial = a.pool()
    require([initial[k] for k in ("size", "active", "queued", "remaining", "rejected", "generation")]
            == [1, 1, 1, 0, 1, 0], "not saturated")
    first = s.attempts(jid, "first-refusal")
    align = {r["slot_no"]: r["state"] for r in first if r["stage"] == "ALIGN"}
    require(align == {"0": "RUNNING", "1": "ACCEPTED", "2": "REJECTED"}, align)
    s.mark("first-refusal", pool=initial)
    if phase:
        a.cut("split", phase, job=jid, slot=2)
        a.cut("dequeue", "BEFORE_COMPUTE_TAKE")
    if mode != "SATURATED":
        receipt = a.cmd("TUNE 1 2")
        require(receipt.startswith("APPLIED ") and "growth=1 same=true" in receipt, receipt)
    a.go("denied")
    parked = None
    if phase:
        line = a.hit("split")
        rows = s.attempts(jid, "split")
        reserved = [r["ticket_id"] for r in rows if r["state"] == "RESERVED"]
        require(len(reserved) == int(mode != "SELECTED"), "wrong precondition")
        require(not reserved or reserved[0] in line, "wrong ticket on barrier")
        local = [r["ticket"] for r in a.journal("RESERVE", jid, "ALIGN") if r["attempt"] == "2"]
        require(local == (reserved if phase == "PRE_EXECUTE_ALIGN" else []), "credit taken at wrong cut")
        receipt = a.cmd("TUNE 2 2")
        require(receipt.startswith("APPLIED ") and "growth=2 same=true" in receipt, receipt)
        a.hit("dequeue")
        full = a.pool()
        s.mark("split", phase=phase, hit=line, pool=full, reserved=reserved, charged=local)
        require([full[k] for k in ("size", "core", "max", "queued", "remaining", "generation", "rejected")]
                == [2, 2, 2, 1, 0, 2, 1] and initial["queue"] == full["queue"], "dequeue missed")
        a.go("split")
        deferred = a.seen("GROWTH_DEFERRED", jid, "ALIGN")
        parked = deferred["ticket"]
        rows = s.attempts(jid, "deferred")
        require([r["ticket_id"] for r in rows if r["state"] == "RESERVED"] == [parked]
                and (not reserved or reserved == [parked]), "reservation replaced")
        require(details(deferred["detail"])["held"] == "2" and a.pool()["rejected"] == 1, "deferral cost")
        if not timer:
            a.go("dequeue")
    if timer:
        a.seen("DB_REJECTED", jid, "ALIGN", 2)
        if phase:
            a.go("dequeue")
    else:
        wait(lambda: [r for r in a.journal("START", jid, "ALIGN") if r["slot"] == "2"], label="third start")
    a.go("busy")
    result = a.finish(jid, "OVERLOADED" if timer else "OK")
    a.seen("RECLAIM", jid)
    end = a.pool()
    require(result["planned"] == 3 and end["rejected"] == (2 if timer else 1), "unexpected plan or refusals")
    if not timer:
        downloads(a, result)
    return dict(mode=mode, job=jid, delay_ms=delay, parked=parked, initial=initial, end=end, result=result)


def deadline(s, mode):
    lease, pulse = R2[mode]
    retry = mode != "normal"
    a = s.node(options=["--sc.job-seconds=5", "--simcompare.scheduler.active-jobs=1",
                        f"--sc.lease-ms={lease}", f"--sc.pulse-ms={pulse}"])
    jid = a.jobs(a.submit(a.item()))[0]["jobId"]
    a.cut("first", "START_READ", job=jid)
    # Phase the first claim just after a pulse boundary. This is only to arrange the
    # interleaving. All eligibility, release and deadline decisions below use MySQL time.
    if mode in ("default", "twopulse"):
        opened = datetime.fromisoformat(events(a.home)[0]["utc"].replace("Z", "+00:00"))
        elapsed = (datetime.now(timezone.utc) - opened).total_seconds()
        time.sleep((.12 - elapsed) % (pulse / 1000))
    a.cmd("ON CLAIM")
    a.hit("first")
    first = s.job(jid, "first-start")
    original = first["deadline_at"]
    require(first["epoch"] == "1" and first["lease_until"] <= original, "first lease")
    s.attempts(jid, "first-start")
    if retry:
        a.cmd("IO 1")
        a.cut("second", "START_READ", job=jid)
    label = "first"
    seen_running = seen_terminal = last_live_api = first_terminal_api = None
    phase = None
    limit = time.monotonic() + 22
    while time.monotonic() < limit:
        row = s.job(jid, "timeline")
        api = a.job(jid)
        offset = int(row["offset_us"])
        require(row["deadline_at"] == original, "deadline changed")
        if row["lease_until"] != "NULL":
            require(row["lease_until"] <= original, "uncapped lease")
        if row["state"] in ("FAILED", "SUCCEEDED"):
            seen_terminal = seen_terminal or row
        else:
            seen_running = row
        if api["status"] in ("FAILED", "SUCCEEDED"):
            first_terminal_api = first_terminal_api or api
        else:
            last_live_api = api
        if retry and label == "first" and offset >= -870000:
            s.mark("release-first", db=row, api=api)
            a.go("first")
            a.line("IO_FAULT " + jid)
            try:
                a.hit("second")
            except TimeoutError as ex:
                rows = s.attempts(jid, "missed")
                if not any(t["epoch"] == "2" and t["started_at"] != "NULL" for t in rows):
                    raise MissedWindow("second READ never started before deadline") from ex
                raise
            label = "second"
            phase = s.job(jid, "second-start")
            read = s.attempts(jid, "second-start")
            require(len(read) == 2 and read[0]["state"] == "FAILED" and read[0]["kind"] == "INFRA"
                    and read[1]["started_at"] < original and read[1]["epoch"] == "2"
                    and phase["failure_count"] == "1" and phase["epoch"] == "2"
                    and phase["deadline_at"] == original and phase["lease_until"] <= original, "retry")
        if offset >= 5000000:
            break
        time.sleep(.015 if offset < 300000 else .065)
    else:
        raise TimeoutError("no DB deadline+5s observation")
    require((not retry or label == "second") and seen_running and seen_terminal, "missing SQL transition")
    require(last_live_api and first_terminal_api, "missing HTTP transition")
    held = s.snapshot("held", ("job", "attempt", "event", "snapshot", "report", "shard", "batch"))
    tid = held["attempt"][-1]["ticket_id"]
    require(held["attempt"][-1]["state"] == "ABANDONED" and
            not any(r["ticket"] == tid and r["event"] in ("RELEASE", "RETURN") for r in events(a.home)),
            "credit released before worker return")
    require(not any(r["epoch"] == ("2" if retry else "1") for r in a.journal("RECLAIM", jid)), "reclaimed")
    require(row["state"] == api["status"] == "FAILED" and row["code"] == api["code"] == "JOB_DEADLINE"
            and 0 <= int(row["settled_us"]) <= 5000000, "late or wrong settlement")
    pulses = [r["epoch"] for r in a.journal("RENEWED", jid)]
    if mode == "twopulse" and pulses.count("1") < 2:
        raise MissedWindow("fewer than two successful first-epoch renewals")
    if mode in ("default", "twopulse") and "2" in pulses:
        raise MissedWindow("retry renewed before expiry")
    s.mark("held", blocked=tid, db=row, api=api, renewals=pulses)
    a.go(label)
    a.seen("RECLAIM", jid, count=2 if retry else 1)
    require(a.finish(jid, "JOB_DEADLINE") == api, "late return changed API")
    after = s.snapshot("returned", ("job", "attempt", "event", "snapshot", "report", "shard", "batch"))
    require(all(held[k] == after[k] for k in held if k != "clock"), "late publication or mutation")
    return dict(mode=mode, job=jid, lease_ms=lease, pulse_ms=pulse, first=first, retry=phase, renewals=pulses,
                last_live=seen_running, first_terminal=seen_terminal, last_live_http=last_live_api,
                first_terminal_http=first_terminal_api, at_five=row, http_at_five=api, blocked=tid,
                settled_us=int(row["settled_us"]), unchanged=True)
