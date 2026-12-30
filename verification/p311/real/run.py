"""Run from the repository root after clean install. See README.md for prerequisites."""
from argparse import ArgumentParser
from functools import partial
from pathlib import Path
import sys
import traceback
import zipfile

from instance import Instance, digest, require, save, utc
from lab import MissedWindow, Scene, tree
from proof import verify
from regression import fairness, flush
from dual import compete, handover
from windows import R1, R2, saturation, deadline, smoke


def matrix():
    cases = {"smoke": smoke}
    for mode in R1:
        count = 3 if mode in ("SELECTED", "AFTER_RESERVE", "PRE_EXECUTE") else 1
        for i in range(1, count + 1):
            cases[f"r1-{mode}-{i}"] = partial(saturation, mode=mode)
    for mode in R2:
        count = 3 if mode in ("default", "twopulse") else 1
        for i in range(1, count + 1):
            cases[f"r2-{mode}-{i}"] = partial(deadline, mode=mode)
    cases["dual-race"] = compete
    for mode in ("crash", "late", "outage"):
        cases["dual-" + mode] = partial(handover, mode=mode)
    for mode in ("ready", "retry", "expired", "future"):
        cases["r3-" + mode] = partial(fairness, mode=mode)
    for mode in ("two", "takeover", "rollback", "lost"):
        cases["r4-" + mode] = partial(flush, mode=mode)
    return cases


def run_case(db, folder, api, classes, exercise):
    record = dict(case=folder.name, start=utc(), status="FAIL", server_uuid=db.uuid)
    try:
        scene = Scene(db, folder, api, classes)
        record["schema"] = scene.name
        try:
            observed = exercise(scene)
            save(folder / "result.json", observed)
        except Exception:
            (folder / "exception.log").write_text(traceback.format_exc(), encoding="utf-8")
            raise
        finally:
            scene.close()
        save(folder / "proof.json", verify(folder))
        record["status"] = "PASS"
    except Exception as exc:
        record.update(status="INVALID" if isinstance(exc, MissedWindow) else "FAIL", cause=str(exc)[:600])
        folder.mkdir(parents=True, exist_ok=True)
        (folder / "failure.log").write_text(traceback.format_exc(), encoding="utf-8")
    record["end"] = utc()
    save(folder / "verdict.json", record)
    return record


def main():
    cases = matrix()
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--mysql-home", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--only", nargs="+", choices=tuple(cases))
    args = parser.parse_args()
    require(__debug__ and sys.version_info >= (3, 10), "Python 3.10+ without -O")
    folder = args.out.resolve()
    require(not folder.is_relative_to(Path.cwd()) and not folder.exists(), "fresh external run directory")
    target = Path("compare-api/target").resolve(strict=True)
    api = target / "compare-api-3.0.0.jar"
    classes = target / "test-classes"
    require((classes / "dev/simcompare/service/LabMain.class").is_file(), "test-compile required")
    with zipfile.ZipFile(api) as jar:
        require(not jar.testzip() and not any("LabMain" in name or "TestCompletion" in name
                or "sqlite-jdbc" in name.lower() for name in jar.namelist()), "unexpected JAR contents")
    selected = args.only or list(cases)
    require(len(selected) == len(set(selected)), "duplicate run id")
    folder.mkdir(parents=True)
    save(folder / "inputs.json", dict(cases=selected, api=digest(api.read_bytes()), test_classes=tree(classes)))
    results = {}
    with Instance(args.mysql_home, folder / "server") as db:
        for name in selected:
            print(utc(), "START", name, flush=True)
            record = run_case(db, folder / name, api, classes, cases[name])
            results[name] = record
            print(utc(), name, record["status"], record.get("cause", ""), flush=True)
    save(folder / "verdicts.json", results)
    return int(any(r["status"] != "PASS" for r in results.values()))


if __name__ == "__main__":
    sys.exit(main())
