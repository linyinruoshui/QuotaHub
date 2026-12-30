"""Rebuild balances and outcomes from raw SQL, all journal segments and received files."""
from collections import Counter, defaultdict
from datetime import datetime
import json
from pathlib import Path
import sys

from instance import digest, require
from lab import TABLES, details, events, tree
from windows import R1, SNAP, REPORT


def load(path):
    return json.loads(path.read_text(encoding="utf-8"))


def lines(path):
    return [json.loads(s) for s in path.read_text(encoding="utf-8").splitlines()]


def micros(start, end):
    diff = datetime.fromisoformat(end) - datetime.fromisoformat(start)
    return diff.days * 86400000000 + diff.seconds * 1000000 + diff.microseconds


def validate_node(folder, jobs, attempts, seen):
    log = events(folder)
    spawn, *_, end = lines(folder / "process.jsonl")
    require(spawn["event"] == "spawn" and end["event"] == "exit", "process log")
    crashed = end["crash"]
    require(crashed == (end["code"] != 0), "process exit")
    command = spawn["command"]
    origins = (folder / "origins.txt").read_text(encoding="utf-8").splitlines()
    for name, source in (("persistence.Database", "compare-persistence-"), ("persistence.Attempts", "compare-persistence-"),
                         ("persistence.LeaseQueue", "compare-persistence-"), ("persistence.Fenced", "compare-persistence-"),
                         ("persistence.Publications", "compare-persistence-"), ("service.Resident", "BOOT-INF/classes"),
                         ("pool.ManagedExecutor", "pool-core-"), ("pool.PoolRegistry", "pool-core-"),
                         ("core.Flyway", "flyway-core-"), ("jdbc.ConnectionImpl", "mysql-connector-j-")):
        match, = [v for v in origins if "." + name + " source:" in v]
        require(source in match and "BOOT-INF/" in match, "foreign class " + name)
    if any(row["event"] == "CLAIM" for row in log):
        require(any("service.DurableFlow source:" in x and "BOOT-INF/classes" in x for x in origins), "flow")
    if "-jar" in command:
        require(not any("LabMain" in x for x in origins), "smoke must be uninstrumented")
    else:
        require(any("LabMain source:" in x and "test-classes" in x for x in origins), "test origin")
    limits = {"io": (6, 2), "compute": (12, 4)}
    for flag in command:
        for pool in limits:
            for i, suffix in enumerate(("global", "per-batch")):
                if flag.startswith(f"--simcompare.scheduler.{pool}-{suffix}="):
                    pair = list(limits[pool])
                    pair[i] = int(flag.split("=")[1])
                    limits[pool] = tuple(pair)
    steps = defaultdict(list)
    accounts = {k: Counter() for k in limits}
    change = {"RESERVE": 1, "RELEASE": -1, "GROWTH_DEFERRED": -1, "RESUME_RESERVED": 1}
    counts = dict(EXECUTE="submitted", ACCEPTED="accepted", START_LOCAL="started", RETURN="exited",
                  REJECTED="rejected", GROWTH_DEFERRED="revoked")
    balances, totals, cleanup = Counter(), {}, []
    previous = -1
    for row in log:
        key, ticket, pool = row["event"], row["ticket"], row["pool"]
        info = details(row["detail"])
        require(row["owner"] == end["owner"] and row["pid"] == str(end["pid"]), "process mismatch")
        require(previous <= int(row["mono_ns"]), "non-monotonic journal")
        previous = int(row["mono_ns"])
        require(key not in ("LEDGER_ERROR", "OWNER_ERROR", "DUPLICATE_RETURN"), key)
        if key == "TOTAL":
            require(info["pool"] not in totals, "duplicate totals")
            totals[info["pool"]] = info
        if key == "CLEANUP":
            cleanup.append(info)
        if not ticket:
            require(key not in counts and key not in change, "missing ticket")
            continue
        t = attempts[ticket]
        require(pool not in totals and row["batch"] == jobs[t["job_id"]]["batch_id"], "batch or total")
        require(all(row[k] == t[v] for k, v in (("owner", "process_id"), ("job", "job_id"), ("epoch", "epoch"),
                    ("stage", "stage"), ("slot", "slot_no"), ("attempt", "attempt_no"))), "ticket mismatch")
        require(pool == ("io" if t["stage"] in ("READ", "FLUSH", "RESTORE", "RESTORE_PARTS", "SNAPSHOT", "REPORT")
                         else "compute"), "foreign lane")
        stats = accounts[pool]
        steps[ticket].append(key)
        if key in counts:
            stats[counts[key]] += 1
        if key == "START_LOCAL":
            require(info["owned"] == "true" and row["thread"].startswith("sc-io-" if pool == "io" else "sc-cpu-"),
                    "unexpected worker")
        if key in change:
            delta = change[key]
            stats["reserved" if delta > 0 else "released"] += 1
            stats["held"] += delta
            stats["peak"] = max(stats["held"], stats["peak"])
            k = (pool, row["batch"])
            balances[k] += delta
            require(0 <= balances[k] == int(info["batchHeld"]) <= limits[pool][1] and
                    balances[k] <= stats["held"] == int(info["held"]) <= limits[pool][0], "credit bound")
            if key == "RELEASE" and info["why"] == "UNSTARTED":
                stats["removed"] += 1
    for ticket, history in steps.items():
        require(ticket not in seen, "ticket crossed processes")
        seen.add(ticket)
        t = attempts[ticket]
        path = [k for k in history if k in change or k == "EXECUTE"]
        middle = ["GROWTH_DEFERRED", "RESUME_RESERVED"] * history.count("GROWTH_DEFERRED")
        expected = ["RESERVE", *middle, "EXECUTE", "RELEASE"]
        require(path == expected or (crashed and path == expected[:-1] and t["state"] == "ABANDONED"),
                f"{ticket} credit path {path}")
        require(t["reserved_at"] <= t["ended_at"] and t["ended_at"] != "NULL", "unsettled attempt")
        if t["state"] == "REJECTED":
            require(history[-3:] == ["RELEASE", "REJECTED", "DB_REJECTED"]
                    and t["accepted_at"] == t["started_at"] == "NULL"
                    and not {"ACCEPTED", "START_LOCAL", "DB_ACCEPTED", "START", "RETURN"}.intersection(history),
                    "refused work executed")
        else:
            require(history.count("ACCEPTED") == history.count("DB_ACCEPTED") == 1 and "REJECTED" not in history,
                    "acceptance")
            require(history.index("EXECUTE") < history.index("ACCEPTED") < history.index("DB_ACCEPTED"), "handoff")
            require(t["reserved_at"] <= t["accepted_at"] <= t["ended_at"], "accept clock")
            require(history.count("START") == int(t["started_at"] != "NULL"), "DB start")
            if "START" in history:
                require(history.index("DB_ACCEPTED") < history.index("START")
                        and history.index("EXECUTE") < history.index("START_LOCAL") < history.index("START"),
                        "business before authorization")
                require(t["accepted_at"] <= t["started_at"] <= t["ended_at"], "DB ticket time")
            if t["state"] == "OK":
                require("START" in history and "RETURN" in history, "success without execution")
            if "RELEASE" in history:
                require(history.index("START_LOCAL") < history.index("RETURN") < history.index("RELEASE"),
                        "release order")
    for pool, stats in accounts.items():
        stats["poolRefusals"] = stats["rejected"]
        if not crashed:
            require(stats["reserved"] == stats["released"] == stats["submitted"] + stats["revoked"]
                    and stats["submitted"] == stats["accepted"] + stats["rejected"]
                    and stats["accepted"] == stats["started"] + stats["removed"]
                    and stats["started"] == stats["exited"] and stats["held"] == 0, "unbalanced " + pool)
            require(all(stats[k] == int(v) for k, v in totals[pool].items() if k != "pool"), "wrong total " + pool)
    if not crashed:
        done, = cleanup
        require(done["active"] == done["bytes"] == done["outstanding"] == "0" and not any(balances.values()),
                "cleanup")
    return dict(owner=end["owner"], pid=end["pid"], crash=crashed, balances=accounts,
                ticket_count=len(steps), cleanup=cleanup, rows=len(log))


def objects(folder, data, jobs, attempts):
    root = folder / "objects"
    if sys.platform == "win32":
        root = Path("\\\\?\\" + str(root.resolve()))
    files = tree(root)
    require(files == data["files"], "file changed after observation")
    pointers = set()
    for row in data["input"]:
        require(files[row["object_key"]] == row["sha256"], "input")
    for table in ("shard", "snapshot", "report"):
        for row in data[table]:
            if row["winner"] == "NULL":
                require(jobs[row["job_id"]]["state"] == "FAILED", "unpublished winner")
                continue
            tid = row["winner"]
            ticket = attempts[tid]
            key = row["part_key" if table == "shard" else "object_key"]
            require(ticket["job_id"] == row["job_id"] and ticket["state"] == "OK"
                    and key.startswith(f"obj/{row['job_id']}/e{ticket['epoch']}/{tid}/"), "publication fence")
            if table == "shard":
                require(files[key] == row["part_sha"] and ticket["slot_no"] == row["slot_no"], "part bytes")
                pointers.add(key)
                continue
            members = SNAP if table == "snapshot" else REPORT
            fields = bytearray()
            for name in members:
                k = key + "/" + name
                pointers.add(k)
                for field in (name, files[k]):
                    value = field.encode("utf-8")
                    fields.extend(len(value).to_bytes(4, "big") + value)
            require(digest(fields) == row["manifest_hash"], "manifest")
    private = sorted(k for k in files if k.startswith("obj/") and k not in pointers)
    require(len(private) == {"dual-late": 4, "r4-rollback": 1}.get(folder.name, 0), "unexplained candidate")
    for p in folder.glob("downloads/*/*"):
        rid, name = p.parent.name, p.name
        report, = [r for r in data["report"] if r["report_id"] == rid]
        snap, = [r for r in data["snapshot"] if r["snapshot_id"] == report["snapshot_id"]]
        if name == "window.csv":
            name = "aligned.csv"
        key = (snap if name in SNAP else report)["object_key"] + "/" + name
        require(digest(p.read_bytes()) == files[key], "download mismatch")
    return dict(published_files=len(pointers), private_candidates=private, total_files=len(files))


def growth(folder, data, journal, observations):
    mode = folder.name.split("-")[1]
    timer = mode in ("SATURATED", "TIMER_AFTER_DEFER")
    delay = {"SATURATED": 150000, "TIMER_AFTER_DEFER": 600000}.get(mode, 3000000)
    first, last = [r for r in data["attempt"] if r["stage"] == "ALIGN" and r["slot_no"] == "2"]
    tid = last["ticket_id"]
    require(first["attempt_no"] == "1" and last["attempt_no"] == "2" and first["kind"] == "SATURATED"
            and first["state"] == "REJECTED" and last["state"] == ("REJECTED" if timer else "OK"), "R1 tickets")
    require(micros(first["ended_at"], first["retry_at"]) == delay, "original backoff")
    target = [r for r in journal if r["ticket"] == tid]
    names = [r["event"] for r in target]
    initial, = [r for r in journal if r["ticket"] == first["ticket_id"] and r["event"] == "REJECTED"]
    execute, = [r for r in target if r["event"] == "EXECUTE"]
    delta = int(execute["mono_ns"]) - int(initial["mono_ns"])
    require((delta >= delay * 1000) == timer and (last["ended_at"] >= first["retry_at"]) == timer,
            "timer vs growth")
    refused = [r for r in journal if r["event"] == "REJECTED"]
    require(len(refused) == (2 if timer else 1) and names.count("START") == int(not timer), "R1 starts")
    require([r["slot"] for r in journal if r["event"] == "READY" and r["stage"] == "ALIGN"] == ["0", "1", "2"],
            "unexpected plan")
    if R1[mode]:
        cut, = [r for r in observations if r["label"] == "split"]
        require(cut["phase"] == R1[mode] and cut["pool"]["generation"] == cut["pool"]["size"] == 2 and
                cut["pool"]["queued"] == cut["pool"]["rejected"] == 1, "missed full queue")
        require(cut["reserved"] == ([] if mode == "SELECTED" else [tid]) and
                cut["charged"] == ([tid] if R1[mode] == "PRE_EXECUTE_ALIGN" else []), "local vs durable credit")
        defer, = [r for r in target if r["event"] == "GROWTH_DEFERRED"]
        resume, = [r for r in target if r["event"] == "RESUME_RESERVED"]
        d, r = details(defer["detail"]), details(resume["detail"])
        require(d["selected"] == "1" and d["current"] == "2" and r["refusals"] == "1"
                and r["consumedGeneration"] == ("-1" if timer else "2")
                and r["reason"] == ("TIMER" if timer else "GROWTH"), "defer/resume")
        between = journal[journal.index(defer)+1:journal.index(resume)]
        require(not any(x["pool"] == "compute" and x["event"] in ("RESERVE", "EXECUTE", "REJECTED")
                        for x in between), "bypassed deferred head")
        if timer:
            require(int(resume["mono_ns"]) - int(defer["mono_ns"]) < delay*1000, "timer reset on deferral")
    else:
        require("GROWTH_DEFERRED" not in names and "RESUME_RESERVED" not in names, "unexpected deferral")
    return dict(ticket=tid, sequence=names, refused=len(refused), starts=names.count("START"),
                retry_us=delta/1000, planned_delay_us=delay)


def expiry(folder, data, journal, sql):
    mode = folder.name.split("-")[1]
    job, = data["job"]
    retry = mode != "normal"
    target = "2" if retry else "1"
    instant = job["deadline_at"]
    gap = micros(instant, job["finished_at"])
    require(0 <= gap <= 5000000 and job["code"] == "JOB_DEADLINE" and job["state"] == "FAILED"
            and job["epoch"] == str(int(target)+1) and job["failure_count"] == str(int(retry)), "deadline")
    trace = [t["rows"][0] for t in sql if t["step"] == "timeline"]
    require(all(r["deadline_at"] == instant and (r["lease_until"] == "NULL" or r["lease_until"] <= instant)
                for r in trace), "extension")
    check = trace[-1]
    jid = job["job_id"]
    http = [h for h in lines(folder / "A/http.jsonl") if h["path"] == "/jobs/" + jid]
    require(len(http) == len(trace)+1, "unpaired SQL / HTTP observations")
    api = http[-2]
    require(int(check["offset_us"]) >= 5000000 and int(check["settled_us"]) == gap
            and check["state"] == api["response"]["status"] == "FAILED"
            and check["code"] == api["response"]["code"] == "JOB_DEADLINE", "deadline+5")
    claims = [r for r in data["event"] if r["event_name"] == "CLAIMED"]
    require([r["epoch"] for r in claims] == [str(i) for i in range(1, int(target)+2)]
            and claims[-2]["created_at"] < instant <= claims[-1]["created_at"], "claim timing")
    starts = [r["rows"][0] for r in sql if r["step"] in ("first-start", "second-start")
              and "FROM sc_job " in r["sql"]]
    require(len(starts) == int(target) and all(r["deadline_at"] == instant and r["lease_until"] <= instant
            and r["epoch"] == str(i+1) and int(r["failure_count"]) == i for i, r in enumerate(starts)),
            "claim deadline")
    require(all(t["stage"] == "READ" and t["started_at"] < instant for t in data["attempt"]), "unexpected work")
    ticket = data["attempt"][-1]
    require(len(data["attempt"]) == int(target) and ticket["epoch"] == target and
            ticket["started_at"] < instant and ticket["state"] == "ABANDONED", "blocked READ")
    if retry:
        require(data["attempt"][0]["state"] == "FAILED" and data["attempt"][0]["kind"] == "INFRA"
                and len([e for e in journal if e["event"] == "TASK_ERROR"
                         and "NoSuchFileException" in e["detail"]]) == 1, "READ fault")
    pulses = Counter(e["epoch"] for e in journal if e["event"] == "RENEWED")
    if mode in ("default", "twopulse"):
        require(not pulses["2"] and pulses["1"] >= (2 if mode == "twopulse" else 1), "pulse condition")
    stop, = [r for r in journal if r["event"] == "RETIRE" and r["epoch"] == target]
    require(details(stop["detail"])["outstanding"] == "1", "released too early")
    names = [r["event"] for r in journal if r["epoch"] == target]
    path = [e for e in names if e in ("RETIRE", "RETURN", "RELEASE", "LATE", "RECLAIM")]
    require(path == ["RETIRE", "RETURN", "RELEASE", "LATE", "RECLAIM"], "late worker")
    for key in ("held", "returned"):
        cut = load(folder / (key + ".json"))
        require(all(cut[k] == data[k] for k in cut if k != "clock"), "result changed")
    require(not (data["report"] or data["snapshot"] or data["shard"]), "bad timeout publication")
    return dict(settled_us=gap, renewals=pulses, claims=claims, starts=starts,
                last_nonterminal=max(r["observed"] for r in trace if r["state"] != "FAILED"),
                first_terminal=min(r["observed"] for r in trace if r["state"] == "FAILED"),
                last_nonterminal_http=max(h["utc"] for h in http if h["response"]["status"] != "FAILED"),
                first_terminal_http=min(h["utc"] for h in http if h["response"]["status"] == "FAILED"),
                sql_at_five=check["observed"], api_at_five=api["utc"], late=path)


def records(folder, data, sql, nodes):
    identity = load(folder / "identity.json")["result"]
    require(identity["version"].startswith("8.4.") and identity["secure_transport"] == "1"
            and identity["bind_address"] == "127.0.0.1" and identity["port"] != "3306", "server")
    require(all(item["run"] == folder.name and item["sql"].startswith("SELECT ") for item in sql),
            "mixed SQL evidence")
    for table in TABLES:
        rows, = [item["rows"] for item in sql if item["step"] == "final"
                 and item["sql"].startswith("SELECT * FROM sc_" + table + " ")]
        require(rows == data[table], "SQL snapshot mismatch " + table)
    processes = []
    observed = Counter()
    for name in nodes:
        records = lines(folder / name / "process.jsonl")
        start = records[0]
        processes.append(start)
        require(start["schema"] == identity["db_name"] and start["server"] == identity["server_uuid"]
                and start["node"] == name and "--spring.profiles.active=local" in start["command"], "process")
        require(any(row["isolation_level"] == "READ-COMMITTED" and row["tls"].startswith("TLS")
                    and row["cipher"] and row["db_name"] == identity["db_name"]
                    for sample in records if sample["event"] == "connections" for row in sample["rows"]),
                "no TLS application connection")
        sent = [(x["number"], x["text"]) for x in records if x["event"] == "command"]
        ack = [(x["number"], x["text"]) for x in records if x["event"] == "ack"]
        require(sent == ack and [int(n) for n, _ in sent] == list(range(1, len(sent)+1)), "control ACK")
        migrations, engines = [q["rows"] for q in sql if q["step"] == name + "-ready"]
        require([(r["version"], r["checksum"], r["success"]) for r in migrations] ==
                [("1", "443573602", "1"), ("2", "-1639991886", "1")], "Flyway history")
        require({(r["name_"], r["engine_"]) for r in engines} == {("sc_" + k, "InnoDB") for k in TABLES},
                "business tables")
        for e in events(folder / name):
            if e["event"] in ("CLAIM", "CLAIM_FAILED"):
                observed[e["job"], e["epoch"], e["owner"], details(e["detail"])["turn"]] += 1
    for key in ("port", "pid"):
        require(len({p[key] for p in processes}) == len(processes), "shared " + key)
    require(len({n["owner"] for n in nodes.values()}) == len(nodes), "shared owner")
    expected = Counter((e["job_id"], e["epoch"], e["process_id"], e["turn_no"])
                       for e in data["event"] if e["event_name"] == "CLAIMED")
    owners = {(job, epoch): owner for job, epoch, owner, _ in expected}
    require(observed == expected and len(owners) == expected.total(), "claim mismatch or split epoch")
    chains = defaultdict(list)
    for t in data["attempt"]:
        require(owners[t["job_id"], t["epoch"]] == t["process_id"], "wrong lease holder")
        chains[t["job_id"], t["stage"], t["slot_no"]].append(int(t["attempt_no"]))
    require(all(chain == list(range(1, len(chain)+1)) for chain in chains.values()), "attempt sequence")
    return dict(claims=len(owners), chains=len(chains), sql=len(sql), schema=identity["db_name"],
                server=identity["server_uuid"])

def verify(folder):
    data = load(folder / "final.json")
    sql = lines(folder / "sql.jsonl")
    jobs = {r["job_id"]: r for r in data["job"]}
    attempts = {r["ticket_id"]: r for r in data["attempt"]}
    require(jobs and len(jobs) == len(data["job"]) and len(attempts) == len(data["attempt"]), "missing job or duplicate ticket")
    terminals = Counter(r["terminal_key"] for r in data["event"] if r["terminal_key"] != "NULL")
    require(terminals == Counter(jobs.keys()), "terminal uniqueness")
    for job in jobs.values():
        require(job["state"] in ("SUCCEEDED", "FAILED") and job["lease_owner"] == job["lease_until"] == "NULL",
                "live lease")
        if job["state"] == "SUCCEEDED":
            require(sum(r["job_id"] == job["job_id"] for r in data["report"]) == 1, "report count")
            if job["kind"] == "INITIAL":
                require(sum(r["job_id"] == job["job_id"] for r in data["snapshot"]) == 1
                        and job["planned"] == job["merged"], "snapshot count")
    for batch in data["batch"]:
        group = [j for j in jobs.values() if j["kind"] == "INITIAL" and j["batch_id"] == batch["batch_id"]]
        require(len(group) == int(batch["total"]) and sum(j["state"] == "SUCCEEDED" for j in group) == int(batch["ok_count"])
                and sum(j["state"] == "FAILED" for j in group) == int(batch["fail_count"]), "batch aggregate")
    seen = set()
    nodes = {n: validate_node(folder / n, jobs, attempts, seen) for n in ("A", "B") if (folder / n).is_dir()}
    require(seen == set(attempts), "unmapped ticket")
    proof = dict(jobs=len(jobs), attempts=len(attempts), nodes=nodes, files=objects(folder, data, jobs, attempts),
                 database=records(folder, data, sql, nodes))
    if folder.name.startswith("r1-"):
        proof["growth"] = growth(folder, data, events(folder / "A"), lines(folder / "observations.jsonl"))
    if folder.name.startswith("r2-"):
        proof["deadline"] = expiry(folder, data, events(folder / "A"), sql)
    return proof


if __name__ == "__main__":
    root = Path(sys.argv[1]).resolve(strict=True)
    for case in load(root / "inputs.json")["cases"]:
        print(case, json.dumps(verify(root / case), sort_keys=True))
