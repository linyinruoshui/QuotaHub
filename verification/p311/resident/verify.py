"""Replay the six synthetic Resident scenarios independently of the Java probe's assertions."""
import argparse
import csv
import json
from collections import Counter, defaultdict
from pathlib import Path

CASES = ("SELECTED", "AFTER_RESERVE", "PRE_EXECUTE", "MAX_ONLY", "SATURATED", "TIMER_AFTER_DEFER")
LIMIT = {"io": 2, "compute": 3}
CREDITS = {"RESERVE": 1, "RESUME_RESERVED": 1, "RELEASE": -1, "GROWTH_DEFERRED": -1}
COUNTS = {"EXECUTE": "submitted", "ACCEPTED": "accepted", "REJECTED": "rejected",
          "START_LOCAL": "started", "RETURN": "exited", "GROWTH_DEFERRED": "revoked"}


def check(ok, msg):
    if not ok:
        raise ValueError(msg)


def detail(row):
    return dict(piece.split("=", 1) for piece in row["detail"].split() if "=" in piece)


def verify(folder, baseline=False):
    mode = folder.name
    timer = mode in ("SATURATED", "TIMER_AFTER_DEFER")
    failed = timer or (baseline and mode != "MAX_ONLY")
    deferred = not baseline and mode not in ("MAX_ONLY", "SATURATED")
    rows = json.loads((folder / "attempts.json").read_text(encoding="utf-8"))
    attempts = {a["ticket_id"]: a for a in rows}
    expected = {("READ", -1, 1), ("ALIGN", 0, 1), ("ALIGN", 1, 1), ("ALIGN", 2, 1), ("ALIGN", 2, 2)}
    if not failed:
        expected.add(("REPORT", -1, 1))
    keys = {(a["stage"], a["slot_no"], a["attempt_no"]): a["ticket_id"] for a in rows}
    check(len(attempts) == len(rows) == len(expected) and keys.keys() == expected, "ticket set")
    first, last = (keys["ALIGN", 2, n] for n in (1, 2))
    stats = {p: Counter(dict.fromkeys(COUNTS.values(), 0)) for p in LIMIT}
    batches, history, totals = Counter(), defaultdict(dict), {}
    cleanup, terminal = [], []
    previous, process = -1, None
    for file in sorted(folder.glob("events-*.tsv")):
        with file.open(encoding="utf-8", newline="") as stream:
            for row in csv.DictReader(stream, delimiter="\t"):
                e, t, d = row["event"], row["ticket"], detail(row)
                process = process or (row["owner"], row["pid"])
                check(process == (row["owner"], row["pid"]), "process mismatch")
                check(int(row["mono_ns"]) >= previous, "journal clock moved backwards")
                previous = int(row["mono_ns"])
                check(e not in {"OWNER_ERROR", "LEDGER_ERROR", "DUPLICATE_RETURN", "CAS_MISS"}, e)
                if e == "TOTAL":
                    check(d["pool"] not in totals, "duplicate total")
                    totals[d["pool"]] = d
                if e == "CLEANUP":
                    cleanup.append(d)
                if e == "RETIRE":
                    terminal.append(d["reason"])
                if not t:
                    check(e not in CREDITS and e not in COUNTS, "missing ticket on " + e)
                    continue
                a = attempts[t]
                pool = "compute" if a["stage"] == "ALIGN" else "io"
                check(row["pool"] == pool and row["batch"] == "batch" and pool not in totals, "wrong lane")
                for name, field in (("job", "job_id"), ("owner", "process_id"), ("epoch", "epoch"),
                                    ("stage", "stage"), ("slot", "slot_no"), ("attempt", "attempt_no")):
                    check(row[name] == str(a[field]), f"{t} {name} mismatch")
                h, c = history[t], stats[pool]
                check(e not in h, f"{t} duplicate {e}")
                h[e] = row
                if e in COUNTS:
                    c[COUNTS[e]] += 1
                if e == "START_LOCAL":
                    check(d["owned"] == "true" and row["thread"].startswith(f"probe-{pool}-"), "foreign worker")
                if e in CREDITS:
                    batch = (pool, row["batch"])
                    delta = CREDITS[e]
                    c["reserved" if delta > 0 else "released"] += 1
                    c["held"] += delta
                    batches[batch] += delta
                    c["peak"] = max(c["peak"], c["held"])
                    check(0 <= batches[batch] == int(d["batchHeld"]) <= c["held"] == int(d["held"]) <= LIMIT[pool],
                          f"{t} credit mismatch after {e}")

    check(terminal == ["OVERLOADED" if failed else "SUCCEEDED"], "terminal status")
    check(len(cleanup) == 1 and all(cleanup[0][k] == "0" for k in ("active", "bytes", "outstanding")), "cleanup")
    check(history.keys() == attempts.keys() and not any(batches.values()), "unmapped ticket or outstanding batch")
    for t, h in history.items():
        a = attempts[t]
        reject = t == first or (t == last and failed)
        stopped = failed and a["slot_no"] in (0, 1)
        state = "REJECTED" if reject else "CANCELLED" if stopped else "OK"
        check(a["state"] == state and a["reserved_at"] <= a["ended_at"], f"{t} database terminal")
        path = [k for k in h if k in CREDITS or k == "EXECUTE"]
        is_parked = t == last and deferred
        middle = ["GROWTH_DEFERRED", "RESUME_RESERVED"] if is_parked else []
        check(path == ["RESERVE", *middle, "EXECUTE", "RELEASE"], f"{t} invalid lifecycle {path}")
        if is_parked:
            parked, resume = detail(h["GROWTH_DEFERRED"]), detail(h["RESUME_RESERVED"])
            check((parked["selected"], parked["current"]) == ("1", "2"), "wrong generation")
            check(resume["reason"] == ("TIMER" if timer else "GROWTH"), "wrong wakeup")
            check(resume["consumedGeneration"] == ("-1" if timer else "2"), "wrong resumed generation")
        events = list(h)
        def ordered(*required):
            positions = [events.index(k) for k in required]
            check(positions == sorted(positions), f"{t} expected {required}")
        if reject:
            ordered("RELEASE", "REJECTED", "DB_REJECTED")
            check(detail(h["RELEASE"])["why"] == "REJECTED" and a["kind"] == "SATURATED", "wrong refusal")
            check(not h.keys() & {"ACCEPTED", "DB_ACCEPTED", "START_LOCAL", "START", "RETURN"}
                  and a["accepted_at"] is None and a["started_at"] is None, "refused work ran")
        else:
            ordered("EXECUTE", "START_LOCAL", "RETURN", "RELEASE")
            ordered("EXECUTE", "ACCEPTED", "DB_ACCEPTED", "RELEASE")
            check(detail(h["RELEASE"])["why"] == "EXIT" and "REJECTED" not in h, "wrong exit")
            check(a["reserved_at"] <= a["accepted_at"] <= a["ended_at"], "DB acceptance order")
            check(("START" in h) == (a["started_at"] is not None), "DB start mismatch")
            if "START" in h:
                ordered("DB_ACCEPTED", "START", "RETURN")
                ordered("START_LOCAL", "START")
                check(a["accepted_at"] <= a["started_at"] <= a["ended_at"], "DB start order")
            else:
                check(stopped, "successful ticket never started")

    elapsed = int(history[last]["EXECUTE"]["mono_ns"]) - int(history[first]["REJECTED"]["mono_ns"])
    delay = int(detail(history[first]["REJECTED"])["delayNs"])
    check(0 < elapsed and (elapsed >= delay) == timer, "timer boundary")
    check(totals.keys() == stats.keys(), "missing totals")
    for pool, c in stats.items():
        c["poolRefusals"] = c["rejected"]
        c["removed"] = 0  # all non-rejected tickets in this fixture reach START_LOCAL
        check(c["held"] == 0 and c["submitted"] == c["accepted"] + c["rejected"]
              and c["accepted"] == c["started"] == c["exited"]
              and c["reserved"] == c["released"] == c["submitted"] + c["revoked"], "unbalanced " + pool)
        for k, value in c.items():
            check(int(totals[pool][k]) == value, f"{pool} summary mismatch for {k}")
    return stats


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--baseline", action="store_true", help="verify four original P3.1 cases")
    args = parser.parse_args()
    for mode in CASES:
        if args.baseline and mode in ("SELECTED", "TIMER_AFTER_DEFER"):
            continue
        result = verify(args.directory / mode, args.baseline)
        print(mode, "PASS", json.dumps(result, sort_keys=True))
