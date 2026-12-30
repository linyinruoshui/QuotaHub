"""Owned, loopback-only MySQL 8.4. No Docker/service state or inherited login paths."""
import csv
import hashlib
import io
import json
import os
from pathlib import Path
import re
import secrets
import socket
import subprocess
import time
from datetime import datetime, timezone


def utc():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def save(path, data):
    with path.open("x", encoding="utf-8", newline="\n") as stream:
        json.dump(data, stream, indent=2, ensure_ascii=False)
        stream.write("\n")


def append(path, /, **facts):
    with path.open("a", encoding="utf-8", newline="\n") as stream:
        print(json.dumps({"utc": utc(), **facts}, ensure_ascii=False), file=stream)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def require(condition, reason):
    if not condition:
        raise AssertionError(reason)


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        value = sock.getsockname()[1]
        require(value > 1024 and value != 3306, "dedicated TCP port")
        return value


def environment(tmp):
    ignored = ("JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS", "_JAVA_OPTIONS", "CLASSPATH",
               "SPRING_", "SC_", "MYSQL", "SERVER_", "SIMCOMPARE_")
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith(ignored)}
    env.update(TMP=str(tmp), TEMP=str(tmp), TMPDIR=str(tmp))
    return env


IDENTITY = """SELECT VERSION() version, @@server_uuid server_uuid, DATABASE() db_name,
  UTC_TIMESTAMP(6) observed, @@port port, @@bind_address bind_address,
  @@session.transaction_isolation isolation_level, CURRENT_USER() account,
  @@default_storage_engine engine, @@require_secure_transport secure_transport"""

SESSIONS = """SELECT UTC_TIMESTAMP(6) observed, t.processlist_id connection_id,
  t.processlist_user account, t.processlist_db db_name,
  v.variable_value isolation_level, s.variable_value tls, c.variable_value cipher
FROM performance_schema.threads t
JOIN performance_schema.variables_by_thread v ON v.thread_id=t.thread_id
  AND v.variable_name='transaction_isolation'
JOIN performance_schema.status_by_thread s ON s.thread_id=t.thread_id AND s.variable_name='Ssl_version'
JOIN performance_schema.status_by_thread c ON c.thread_id=t.thread_id AND c.variable_name='Ssl_cipher'
WHERE t.processlist_db=? AND t.processlist_user=? ORDER BY t.processlist_id"""


class Instance:
    """Each invocation creates a new data directory. Only this child's PID and UUID may be stopped."""
    def __init__(self, home, work):
        self.home = Path(home).resolve(strict=True)
        self.work = Path(work).resolve()
        self.work.mkdir(parents=True)
        self.data = self.work / "data"
        self.pid_file = self.work / "owned.pid"
        self.env = environment(self.work)
        self.port = port()
        self.root_password = secrets.token_hex(32)
        self.process = None
        self.uuid = None
        self.starts = 0
        self.schemas = {}
        self.log = self.work / "lifecycle.jsonl"

    def binary(self, name):
        return str((self.home / "bin" / (name + (".exe" if os.name == "nt" else ""))).resolve(strict=True))

    def __enter__(self):
        require(os.name == "nt" or os.geteuid() != 0, "run the lab as a normal user")
        server = self.binary("mysqld")
        version = subprocess.run([server, "--no-defaults", "--version"], cwd=self.work,
                                 env=self.env, check=True, capture_output=True, timeout=10).stdout
        require(b"8.4." in version and b"MariaDB" not in version, "MySQL 8.4 required")
        self.command = [server, "--no-defaults", "--basedir=" + self.home.as_posix(),
                        "--datadir=" + self.data.as_posix(), "--tmpdir=" + self.work.as_posix(),
                        "--pid-file=" + self.pid_file.as_posix(), "--port=" + str(self.port),
                        "--bind-address=127.0.0.1", "--mysqlx=OFF", "--secure-file-priv=NULL",
                        "--local-infile=OFF", "--require-secure-transport=ON", "--skip-log-bin",
                        "--default-time-zone=+00:00", "--innodb-flush-log-at-trx-commit=1",
                        "--innodb-buffer-pool-size=96M", "--innodb-redo-log-capacity=64M"]
        self.command += ["--no-monitor", "--console"] if os.name == "nt" else ["--socket=./lab.sock"]
        require(not self.data.exists(), "reused database")
        started = time.monotonic()
        with (self.work / "initialize.log").open("xb") as stream:
            result = subprocess.run(self.command + ["--initialize-insecure"], cwd=self.work,
                                    env=self.env, stdin=subprocess.DEVNULL, stdout=stream,
                                    stderr=subprocess.STDOUT, timeout=180)
        append(self.log, action="initialize", command=self.command + ["--initialize-insecure"],
               binary_sha256=digest(Path(server).read_bytes()), exit=result.returncode,
               seconds=time.monotonic() - started)
        result.check_returncode()
        init = self.work / "init.sql"
        try:
            fd = os.open(init, os.O_WRONLY | os.O_EXCL | os.O_CREAT, 0o600)
            with os.fdopen(fd, "w", encoding="ascii") as stream:
                stream.write("ALTER USER 'root'@'localhost' IDENTIFIED BY '" + self.root_password + "';\n")
            self.start(init)
            return self
        except BaseException:
            self.__exit__(None, None, None)
            raise
        finally:
            init.unlink(missing_ok=True)

    def __exit__(self, *_):
        if self.process:
            try:
                self.stop()
            finally:
                if self.process and self.process.poll() is None:
                    self.process.kill()
                    self.process.wait(timeout=20)
                    append(self.log, action="emergency-stop", exit=self.process.returncode)
        self.root_password = None
        self.schemas.clear()

    def owned(self):
        return (self.process and self.process.poll() is None and self.pid_file.is_file()
                and self.pid_file.read_text("ascii").strip() == str(self.process.pid))

    def start(self, init=None):
        require(not self.process and (self.uuid or init), "initialize before restart")
        command = self.command + (["--init-file=" + init.as_posix()] if init else [])
        self.starts += 1
        with (self.work / f"server-{self.starts}.log").open("xb") as stream:
            self.process = subprocess.Popen(command, cwd=self.work, env=self.env, stdin=subprocess.DEVNULL,
                                            stdout=stream, stderr=subprocess.STDOUT)
        end = time.monotonic() + 60
        while time.monotonic() < end:
            require(self.process.poll() is None, "mysqld exited during startup")
            if self.owned():
                try:
                    row, = self.query(IDENTITY + ", HEX(@@datadir) location")
                except (RuntimeError, subprocess.TimeoutExpired):
                    time.sleep(.1)
                    continue
                raw = bytes.fromhex(row.pop("location"))
                codecs = ("utf-8", "mbcs") if os.name == "nt" else ("utf-8",)
                require(any(Path(raw.decode(c, "replace")).resolve() == self.data for c in codecs),
                        "unexpected datadir")
                require(row["version"].startswith("8.4.") and row["bind_address"] == "127.0.0.1"
                        and int(row["port"]) == self.port and row["engine"] == "InnoDB"
                        and row["secure_transport"] == "1", "dedicated server configuration")
                require(self.uuid in (None, row["server_uuid"]), "server UUID changed")
                self.uuid = row["server_uuid"]
                append(self.log, action="ready", command=command, pid=self.process.pid, data_verified=True, facts=row)
                return
            time.sleep(.1)
        raise TimeoutError("MySQL initialization")

    def client(self, program, schema=None):
        require(self.owned(), "refusing access outside the owned instance")
        user, password = self.schemas[schema] if schema else ("root", self.root_password)
        return [self.binary(program), "--no-defaults", "--no-login-paths", "--protocol=TCP", "--host=127.0.0.1",
                "--port=" + str(self.port), "--ssl-mode=REQUIRED", "--user=" + user,
                "--connect-timeout=3"], dict(self.env, MYSQL_PWD=password)

    def stop(self):
        row, = self.query("SELECT @@server_uuid id")
        require(self.uuid and self.uuid == row["id"], "foreign instance")
        cmd, env = self.client("mysqladmin")
        result = subprocess.run(cmd + ["shutdown"], env=env, cwd=self.work, capture_output=True, timeout=60)
        result.check_returncode()
        status = self.process.wait(timeout=45)
        append(self.log, action="stop", pid=self.process.pid, server_uuid=self.uuid, exit=status)
        require(status == 0, "MySQL shutdown")
        self.process = None

    def query(self, statement, schema=None, params=()):
        cmd, env = self.client("mysql", schema)
        cmd += ["--batch", "--raw", "--binary-mode", "--default-character-set=utf8mb4"]
        if schema:
            cmd.append(schema)
        if params:
            require(statement.count("?") == len(params), "binding count")
            assignments = []
            for n, value in enumerate(params):
                require(re.fullmatch(r"[A-Za-z0-9_-]+", value), "invalid id")
                assignments.append(f"@p{n}='{value}'")
            statement = ("SET " + ",".join(assignments) + ";\nPREPARE audit FROM '" + statement.replace("'", "''")
                         + "';\nEXECUTE audit USING " + ",".join(f"@p{n}" for n in range(len(params))) + ";")
        result = subprocess.run(cmd, env=env, cwd=self.work, input=statement.encode("utf-8"),
                                capture_output=True, timeout=15)
        if result.returncode:
            error = result.stderr.decode("utf-8", "replace").replace(self.root_password, "[private]")
            for _, secret in self.schemas.values():
                error = error.replace(secret, "[private]")
            raise RuntimeError(f"mysql exit {result.returncode}: " + error[:600])
        return list(csv.DictReader(io.StringIO(result.stdout.decode("utf-8")), delimiter="\t", quoting=csv.QUOTE_NONE))

    def provision(self, folder):
        schema = "scp3" + secrets.token_hex(8)
        user, secret = "sc_" + secrets.token_hex(8), secrets.token_hex(32)
        self.schemas[schema] = (user, secret)
        self.query(f"""CREATE DATABASE {schema} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;
            CREATE USER '{user}'@'127.0.0.1' IDENTIFIED BY '{secret}' REQUIRE SSL;
            GRANT SELECT,INSERT,UPDATE,DELETE,CREATE,DROP,INDEX,ALTER,REFERENCES
            ON {schema}.* TO '{user}'@'127.0.0.1';""")
        require(not self.query("SHOW TABLES", schema), "require fresh schema")
        row, = self.query(IDENTITY, schema)
        require(row["server_uuid"] == self.uuid and row["db_name"] == schema and
                row["account"] == user + "@127.0.0.1", "dedicated application login")
        storage = folder / "objects"
        storage.mkdir()
        (storage / ".scope").write_bytes(schema.encode("ascii"))
        save(folder / "identity.json", dict(initial_tables=0, query=IDENTITY, result=row))
        return dict(SC_DB_NAME=schema, SC_DB_USER=user, SC_DB_PASS=secret, SC_DB_PORT=str(self.port),
                    SC_STORAGE=str(storage))

    def sessions(self, schema):
        return self.query(SESSIONS, params=(schema, self.schemas[schema][0]))
