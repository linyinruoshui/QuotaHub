"""Capture HTTP, stdin, journal, SQL and object evidence for one fresh API scenario."""
from concurrent.futures import ThreadPoolExecutor
import csv
import http.client
import io
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import time

from instance import SESSIONS, append, digest, environment, port, require, save, utc

JOB = """SELECT UTC_TIMESTAMP(6) observed, job_id, batch_id, state, code, epoch, failure_count,
  recoveries, stage, lease_owner, lease_until, eligible_at, deadline_at, finished_at, row_rev, planned, merged,
  TIMESTAMPDIFF(MICROSECOND,deadline_at,finished_at) settled_us,
  TIMESTAMPDIFF(MICROSECOND,deadline_at,UTC_TIMESTAMP(6)) offset_us,
  TIMESTAMPDIFF(MICROSECOND,lease_until,UTC_TIMESTAMP(6)) expired_us
FROM sc_job WHERE job_id=?"""
ATTEMPTS = """SELECT UTC_TIMESTAMP(6) observed, job_id, process_id, epoch, ticket_id, stage, slot_no,
  attempt_no, state, kind, reserved_at, accepted_at, started_at, ended_at, retry_at
FROM sc_attempt WHERE job_id=? ORDER BY stage, slot_no, attempt_no"""
TERMINALS = """SELECT UTC_TIMESTAMP(6) observed, COUNT(*) terminal_count
FROM sc_event WHERE job_id=? AND terminal_key IS NOT NULL"""
MIGRATIONS = "SELECT installed_rank,version,script,checksum,success FROM flyway_schema_history ORDER BY installed_rank"
ENGINES = """SELECT table_name AS name_,engine AS engine_ FROM information_schema.tables
WHERE table_schema=DATABASE() AND table_name LIKE 'sc_%' ORDER BY table_name"""
TABLES = "job attempt event batch input shard report snapshot request dispatch".split()
ORDER = dict(job="created_at,job_id", attempt="job_id,stage,slot_no,attempt_no", event="seq",
             shard="job_id,slot_no", report="report_id", snapshot="snapshot_id", batch="batch_id",
             input="file_id", request="created_at,resource_id", dispatch="lane_id")
DONE = ("SUCCEEDED", "FAILED")
BASE = "/api/v1"
REF = b"channel,frame,value\nA,0,1\nA,1,2\nA,2,3\n"
SIM = b"channel,frame,value\nA,0,1\nA,1,2.10\nA,2,3.25\n"
CLASSES = ("Database", "LeaseQueue", "Fenced", "Attempts", "Publications", "Resident", "DurableFlow",
           "ManagedExecutor", "PoolRegistry", "Flyway", "ConnectionImpl")


class MissedWindow(Exception):
    """Only for a precondition that was never reached, never an assertion after the cut."""


def wait(read, predicate=bool, *, label, timeout=16, interval=.015):
    end = time.monotonic() + timeout
    while True:
        value = read()
        if predicate(value):
            return value
        if time.monotonic() >= end:
            raise TimeoutError(f"{label}: {str(value)[:500]}")
        time.sleep(interval)


def together(*calls):
    with ThreadPoolExecutor(max_workers=len(calls)) as pool:
        futures = [pool.submit(call) for call in calls]
        return [f.result(timeout=35) for f in futures]


def events(folder):
    rows = []
    for file in sorted((folder / "journal").glob("events-*.tsv")):
        text = file.read_text(encoding="utf-8")
        # A live reader may have opened the last segment while its last record was being written.
        rows.extend(csv.DictReader(io.StringIO(text[:text.rfind("\n")+1]), delimiter="\t"))
    return rows


def tree(folder):
    return {p.relative_to(folder).as_posix(): digest(p.read_bytes())
            for p in sorted(folder.rglob("*")) if p.is_file()}


def details(text):
    return dict(p.split("=", 1) for p in text.split() if "=" in p)


class Scene:
    def __init__(self, db, folder, api, classes):
        self.db, self.folder, self.api, self.classes = db, folder, api, classes
        folder.mkdir(parents=True)
        self.cfg = db.provision(folder)
        self.name = self.cfg["SC_DB_NAME"]
        self.storage = folder / "objects"
        if os.name == "nt":
            self.storage = Path("\\\\?\\" + str(self.storage))
        self.nodes = []
        self.tokens = {key: secrets.token_hex(28) for key in ("A", "B")}
        require(self.tokens["A"] != self.tokens["B"], "distinct subjects")

    def query(self, step, sql, *params):
        require(sql.startswith("SELECT ") and ";" not in sql, "observation is read-only")
        result = self.db.query(sql, self.name, params)
        append(self.folder / "sql.jsonl", run=self.folder.name, step=step, sql=sql, params=params, rows=result)
        return result

    def job(self, jid, step="poll"):
        row, = self.query(step, JOB, jid)
        return row

    def attempts(self, jid, step):
        return self.query(step, ATTEMPTS, jid)

    def mark(self, label, **facts):
        append(self.folder / "observations.jsonl", run=self.folder.name, label=label, **facts)

    def snapshot(self, step, tables=TABLES):
        data = {t: self.query(step, "SELECT * FROM sc_" + t + " ORDER BY " + ORDER[t]) for t in tables}
        data["files"] = tree(self.storage)
        data["clock"] = self.query(step, "SELECT UTC_TIMESTAMP(6) observed,@@server_uuid server_uuid,DATABASE() db_name")
        save(self.folder / (step + ".json"), data)
        return data

    def node(self, name="A", options=(), *, plain=False, gated=False, active=False):
        require(name in ("A", "B") and not any(n.name == name for n in self.nodes), "duplicate JVM")
        node = Node(self, name, options, plain, gated, active)
        self.nodes.append(node)
        node.start()
        return node

    def close(self):
        errors = []
        for node in reversed(self.nodes):
            try:
                node.stop()
            except Exception as error:
                errors.append(str(error))
        if self.db.owned():
            self.snapshot("final")
        require(not errors, str(errors))


class Node:
    def __init__(self, scene, name, options, plain, gated, active):
        self.s, self.name, self.plain = scene, name, plain
        self.home = scene.folder / name
        self.home.mkdir()
        self.log = self.home / "console.log"
        self.port = port()
        while self.port in {scene.db.port, *(n.port for n in scene.nodes)}:
            self.port = port()
        self.proc, self.owner, self.serial, self.exited = None, None, 0, False
        self.options = ["--spring.profiles.active=local", "--simcompare.scheduler.drain-timeout=6s", *options]
        probe = self.home / "control"
        probe.mkdir()
        if not active and not plain:
            (probe / "off-CLAIM").touch()
        if gated:
            (probe / "off-FREE_DEQUEUE").touch()

    def trace(self, event, **facts):
        append(self.home / "process.jsonl", node=self.name, event=event, pid=self.proc.pid,
               owner=self.owner, port=self.port, schema=self.s.name, server=self.s.db.uuid, **facts)

    def start(self):
        s = self.s
        env = environment(self.home)
        env.update(s.cfg, SC_HTTP_PORT=str(self.port), SC_JOURNAL=str(self.home / "journal"),
                   SC_GATE_TOKEN_A=s.tokens["A"], SC_GATE_TOKEN_B=s.tokens["B"], SC_STDIN_CLOSE="true")
        cmd = ["java", "-XX:-UsePerfData", "-XX:TieredStopAtLevel=1", "-Xms48m", "-Xmx512m",
               "-Dfile.encoding=UTF-8", "-Dstdout.encoding=UTF-8", "-Dstderr.encoding=UTF-8",
               "-Djava.io.tmpdir=" + str(self.home), "-Duser.home=" + str(self.home),
               "-Xlog:class+load=info:file=classes.log"]
        if self.plain:
            cmd.extend(["-jar", str(s.api)])
        else:
            env["SC_PROBE_DIR"] = str(self.home / "control")
            cmd.extend(["-Dloader.path=" + str(s.classes), "-Dloader.main=dev.simcompare.service.LabMain",
                        "-cp", str(s.api), "org.springframework.boot.loader.launch.PropertiesLauncher"])
        cmd.extend(self.options)
        with self.log.open("xb") as output:
            self.proc = subprocess.Popen(cmd, cwd=self.home, env=env, stdin=subprocess.PIPE,
                                         stdout=output, stderr=subprocess.STDOUT)
        self.trace("spawn", command=cmd, api_sha256=digest(s.api.read_bytes()))
        if not self.plain:
            self.line("CONTROL_READY " + str(self.proc.pid), timeout=55)

        def ready():
            self.live()
            try:
                return self.http("GET", "/jobs/missing", expected=404)["code"] == "NOT_FOUND"
            except (OSError, http.client.HTTPException):
                return False

        wait(ready, label="HTTP ready", timeout=55, interval=.1)
        first = events(self.home)[0]
        require(first["event"] == "OPEN" and first["pid"] == str(self.proc.pid), "journal process")
        self.owner = first["owner"]
        require(self.owner and all(n is self or (n.owner != self.owner and n.proc.pid != self.proc.pid)
                                   for n in s.nodes), "independent JVM owners")
        self.trace("ready")
        self.connections()
        migrations = s.query(self.name + "-ready", MIGRATIONS)
        engines = s.query(self.name + "-ready", ENGINES)
        require([r["version"] for r in migrations] == ["1", "2"] and
                all(r["success"] == "1" and r["checksum"] != "NULL" for r in migrations), "Flyway")
        require(len(engines) == 10 and all(r["engine_"] == "InnoDB" for r in engines), "engines")

    def connections(self):
        s = self.s
        rows = s.db.sessions(s.name)
        self.trace("connections", query=SESSIONS, rows=rows)
        require(any(r["isolation_level"] == "READ-COMMITTED" and r["tls"].startswith("TLS")
                    and r["cipher"] and r["db_name"] == s.name for r in rows), "live JDBC session")
        if not self.plain:
            info = self.cmd("DB_FACTS").split("|")
            require(len({p.split()[0] for p in info}) == len(info) == 3, "pool count")
            self.scheduler_id = info[1].split()[0]
            for p in info:
                require(p.split()[2:5] == [s.db.uuid, s.name, "READ-COMMITTED"]
                        and p.split()[1].startswith("8.4.") and p.split()[-1].startswith("TLS"), p)

    def live(self):
        require(self.proc.poll() is None, f"unexpected exit of {self.name}, inspect {self.log}")

    def line(self, prefix, count=1, timeout=15):
        def read():
            self.live()
            lines = self.log.read_text(encoding="utf-8", errors="replace").splitlines()
            if prefix.startswith("ACK "):
                failed = [x for x in lines if x.startswith("PROBE FAIL " + prefix[4:])]
                require(not failed, failed[:1])
            return [x[6:].split(" at=")[0] for x in lines if x.startswith("PROBE " + prefix) and " at=" in x]
        return wait(read, lambda r: len(r) >= count, timeout=timeout, interval=.004, label=prefix)[count-1]

    def cmd(self, text):
        self.live()
        self.serial += 1
        number = str(self.serial)
        self.trace("command", number=number, text=text)
        self.proc.stdin.write((number + " " + text + "\n").encode("ascii"))
        self.proc.stdin.flush()
        reply = self.line("ACK " + number + " ").split(" ", 2)[2]
        self.trace("ack", number=number, text=text, reply=reply)
        return reply

    def cut(self, name, point, *, job="*", slot="*", kind="HARD", count=1):
        require(self.cmd(f"CUT {name} {kind} {point} {job} {slot} {count}") == "OK", name)

    def hit(self, name, count=1):
        line = self.line("HIT " + name + " ", count)
        self.trace("hit", label=name, line=line)
        return line

    def go(self, name):
        require(self.cmd("GO " + name) == "OK", name)

    def pool(self, pool="compute"):
        return {k: int(v) for k, v in details(self.cmd("POOL " + pool)).items()}

    def stop(self, crash=False):
        if not self.proc or self.exited:
            return
        self.exited = True
        try:
            self.live()
            if crash:
                self.trace("kill-owned-handle")
                self.proc.kill()
            else:
                self.proc.stdin.write(b"STOP\n")
                self.proc.stdin.flush()
            status = self.proc.wait(timeout=40)
            require((status != 0) == crash, f"{self.name} exit {status}")
        finally:
            if self.proc.poll() is None:
                self.proc.kill()
                self.proc.wait(timeout=12)
            self.proc.stdin.close()
            self.trace("exit", code=self.proc.returncode, crash=crash)
            source = self.home / "classes.log"
            if source.exists():
                lines = source.read_text(encoding="utf-8", errors="replace").splitlines()
                names = CLASSES + ("TestCompletion", "LabMain")
                actual = [line for line in lines if any("." + k + " source:" in line for k in names)]
                (self.home / "origins.txt").write_text("\n".join(actual) + "\n", encoding="utf-8")
                require(not any("TestCompletion" in s or "org.sqlite." in s or "sqlite-jdbc" in s.lower()
                                or "/p311/resident" in s
                                for s in lines), "model contamination")
                require(not self.plain or not any("LabMain" in s for s in lines), "instrumented jar")

    def http(self, method, path, body=None, key=None, who="A", expected=200):
        headers = {}
        if who:
            headers["Authorization"] = "Bearer " + self.s.tokens[who]
        if key:
            headers["Idempotency-Key"] = key
        if isinstance(body, bytes):
            headers["Content-Type"] = "text/csv"
        elif body is not None:
            headers["Content-Type"] = "application/json"
            body = json.dumps(body, separators=(",", ":")).encode("utf-8")
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        start = utc()
        try:
            conn.request(method, BASE + path, body=body, headers=headers)
            response = conn.getresponse()
            data = response.read()
            is_json = "application/json" in response.getheader("Content-Type", "")
        finally:
            conn.close()
        parsed = json.loads(data) if is_json else data
        append(self.home / "http.jsonl", node=self.name, start=start, method=method, path=path,
               client="client_" + who.lower() if who else None, key=key, status=response.status,
               request=(body or b"").decode("utf-8"), response=parsed if is_json else None,
               sha256=digest(data), size=len(data))
        require(response.status in (expected if isinstance(expected, tuple) else (expected,)), f"{method} {path} {response.status} != {expected}: {data[:200]}")
        return parsed

    def item(self, *, frames=3, invalid=False):
        ids = []
        for data in (REF, SIM):
            if invalid:
                data += b"A,1,4\n"
            elif frames == 2:
                data = b"\n".join(data.splitlines()[:3]) + b"\n"
            reply = self.http("POST", "/files", data, expected=201)
            require(digest(data) == reply["sha256"], "upload hash")
            ids.append(reply["fileId"])
        return dict(experimentId="run", refFileId=ids[0], simFileId=ids[1], tolerance="0.10", shardKeys=1)

    def submit(self, *items, key="main", expected=202):
        return self.http("POST", "/batches", {"items": items}, key, expected=expected)["batchId"]

    def jobs(self, batch):
        return self.http("GET", "/batches/" + batch)["items"]

    def job(self, jid):
        return self.http("GET", "/jobs/" + jid)

    def finish(self, jid, code="OK"):
        obj = wait(lambda: self.job(jid), lambda j: j["status"] in DONE, label=jid, timeout=35, interval=.05)
        require(obj["status"] == ("SUCCEEDED" if code == "OK" else "FAILED") and obj["code"] == code, obj)
        require(self.s.query("terminal", TERMINALS, jid)[0]["terminal_count"] == "1", "terminal count")
        return obj

    def journal(self, event, job=None, stage=None):
        return [r for r in events(self.home) if r["event"] == event and
                (not job or r["job"] == job) and (not stage or r["stage"] == stage)]

    def seen(self, event, job=None, stage=None, count=1):
        return wait(lambda: self.journal(event, job, stage), lambda r: len(r) >= count, label=event)[count-1]
