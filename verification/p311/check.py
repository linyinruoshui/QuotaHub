"""Run Java 21 P3.1.1 probes against two locally built Spring Boot JARs.

The SQLite projection is confined to a separate JVM with a test-first classpath.
Neither server nor the packaged JARs are modified. Invoke from the project root.
"""
import argparse
import csv
import json
import os
from pathlib import Path
import subprocess
import sys
from zipfile import ZipFile

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
JAVA = ["java", "-XX:-UsePerfData", "-Dfile.encoding=UTF-8"]
JAVAC = JAVA + ["-m", "jdk.compiler/com.sun.tools.javac.Main", "-encoding", "UTF-8", "-proc:none"]


def check(ok, message):
    if not ok:
        raise RuntimeError(message)


def run(cmd, log, cwd, timeout=150):
    with log.open("xb") as fp:
        result = subprocess.run(cmd, cwd=cwd, stdout=fp, stderr=subprocess.STDOUT, timeout=timeout)
    if result.returncode:
        print(log.read_text(encoding="utf-8", errors="replace")[-2000:], file=sys.stderr)
        raise RuntimeError(f"exit {result.returncode}, see {log}")


def prepare(jar, root, kind):
    root.mkdir()
    lib, app, tests = root / "lib", root / "app", root / "tests"
    lib.mkdir()
    tests.mkdir()
    with ZipFile(jar) as archive:
        for entry in archive.infolist():
            name = entry.filename
            if entry.is_dir():
                continue
            if name.startswith("BOOT-INF/classes/"):
                dst = app / name.removeprefix("BOOT-INF/classes/")
            elif name.startswith("BOOT-INF/lib/") and name.endswith(".jar"):
                dst = lib / Path(name).name
            else:
                continue
            check(dst.resolve().is_relative_to(root), "invalid archive path")
            dst.parent.mkdir(parents=True, exist_ok=True)
            with dst.open("xb") as fp:
                fp.write(archive.read(entry))
    cp = os.pathsep.join(map(str, [tests, app, *sorted(lib.glob("*.jar"))]))
    files = sorted((HERE / kind).glob("*.java"))
    if kind == "batch":
        files.append(HERE.parent / "VerifyLedgers.java")
    run([*JAVAC, "-cp", cp, "-d", tests, *files], root / "compile.log", root)
    return [*JAVA, "-cp", cp]


def batch(service, root):
    java = prepare(service, root, "batch")
    runs = [("e1", "TwoGrowth", 30, []), ("e2", "TwoGrowthAsync", 30, []),
            ("e4", "TwoGrowthFree", 120, ["2", "100", "-1"]),
            ("e5", "TwoGrowthFree", 60, ["8", "50", "-1"])]
    for name, cls, count, opts in runs:
        path = root / name
        path.mkdir()
        run([*java, "dev.simcompare.service." + cls, "work", *opts], path / "probe.log", path)
        check(len(list((path / "work").glob("*/status.csv"))) == count, f"incomplete {name}")
        print(f"{name}: {count} cases passed", flush=True)
    run([sys.executable, "-B", HERE / "batch/verify_two.py", *[r[0] for r in runs]],
        root / "cross-check.log", root)
    run([*java, "VerifyLedgers", root], root / "credits.csv", root)
    check(len((root / "credits.csv").read_text().splitlines()) == 481, "incomplete credit audit")


def deadlines(java, root):
    """Require real retries before deadline and exactly one fenced terminal transition."""
    db = [sys.executable, HERE / "resident/ledger.py"]
    run([*java, "dev.simcompare.persistence.FenceBoundaryProbe", *db], root / "fences.log", root)
    for key, lease, pulse, retry in [("default", 15000, 4000, True), ("twopulse", 15000, 1900, True),
                                     ("short", 2600, 450, True), ("normal", 15000, 1900, False)]:
        log = root / f"{key}.log"
        run([*java, "dev.simcompare.service.DeadlineProbe", *db, root / key,
             str(lease), str(pulse), str(retry).lower()], log, root, timeout=60)
        lines = log.read_text(encoding="utf-8").splitlines()

        def read(prefix):
            return json.loads(next(line[len(prefix):] for line in lines if line.startswith(prefix)))

        start = read("started ")[0]
        at_five = read("deadline+5s worker held: ")
        held = read("settlement worker still held: ")
        end = read("worker returned ")[0]
        evidence = read("evidence ")[0]
        check(start["epoch"] == (2 if retry else 1) and start["state"] == "RUNNING" and
              start["past_deadline_ms"] < 0 and start["lease_beyond_deadline_ms"] <= 0, key + ": lease")
        for result in (at_five, held, end):
            check(result["epoch"] == start["epoch"] + 1 and result["state"] == "FAILED" and
                  result["code"] == "JOB_DEADLINE", key + ": incorrect terminal status")
        check(all(evidence[k] == 1 for k in ("terminals", "failures", "abandoned", "cleared")) and
              0 <= evidence["settled_ms"] <= 5000, key + ": late or duplicate result")
        with (root / key / "events-000001.tsv").open(encoding="utf-8") as fp:
            events = list(csv.DictReader(fp, delimiter="\t"))
        if key == "twopulse":
            check(sum(r["event"] == "RENEWED" and r["epoch"] == "1" for r in events) >= 2, "missing pulses")
        check(any(r["event"] == "CLEANUP" and "active=0 bytes=0 outstanding=0" in r["detail"]
                  for r in events), key + ": resources still held")
        print(f"{key}: terminal at deadline + {evidence['settled_ms']} ms (row model)", flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("out", type=Path, help="fresh results directory")
    p.add_argument("--service", type=Path, default=ROOT / "compare-service/target/compare-service-3.0.0.jar")
    p.add_argument("--api", type=Path, default=ROOT / "compare-api/target/compare-api-3.0.0.jar")
    p.add_argument("--only", choices=["batch", "resident", "deadlines"])
    a = p.parse_args()
    check(sys.flags.optimize == 0, "enable assertions")
    out = a.out.resolve()
    out.mkdir(parents=True)
    if a.only in (None, "batch"):
        batch(a.service.resolve(strict=True), out / "batch")
    if a.only != "batch":
        root = out / "api"
        java = prepare(a.api.resolve(strict=True), root, "resident")
        if a.only in (None, "resident"):
            run([*java, "dev.simcompare.service.ResidentGrowthProbe", sys.executable,
                 HERE / "resident/ledger.py", root, "false"], root / "resident.log", root)
            run([sys.executable, "-B", HERE / "resident/verify.py", root], root / "ledger.log", root)
            print("resident: six scenarios passed (row model)", flush=True)
        if a.only in (None, "deadlines"):
            deadlines(java, root)
    print("PASS", out)


if __name__ == "__main__":
    main()
