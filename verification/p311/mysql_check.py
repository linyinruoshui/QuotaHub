"""Run the QuotaHub MySQL contract tests on an isolated, disposable MySQL 8.4 container."""
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[2]


def main():
    docker = shutil.which("docker")
    maven = shutil.which("mvn")
    if not docker or not maven:
        raise SystemExit("Docker and Maven must be on PATH")
    tag = secrets.token_hex(6)
    user = "sc_" + tag
    name = "scp3" + tag
    password = secrets.token_hex(24)
    env = dict(os.environ, MYSQL_USER=user, MYSQL_PASSWORD=password,
               MYSQL_DATABASE=name, MYSQL_ROOT_PASSWORD=secrets.token_hex(32))
    # No bind mount, shared volume, pre-existing database, fixed port or supplied credential.
    cid = subprocess.check_output(
        [docker, "run", "--detach", "--rm", "--publish", "127.0.0.1::3306",
         "--env", "MYSQL_DATABASE", "--env", "MYSQL_USER", "--env", "MYSQL_PASSWORD",
         "--env", "MYSQL_ROOT_PASSWORD", "mysql:8.4"], env=env, text=True).strip()
    try:
        deadline = time.monotonic() + 150
        while True:
            # Test the provisioned user via TCP. The bootstrap server only uses a local socket.
            if subprocess.run([docker, "exec", cid, "sh", "-c",
                               'MYSQL_PWD="$MYSQL_PASSWORD" mysql -h127.0.0.1 --ssl-mode=REQUIRED '
                               '-u"$MYSQL_USER" "$MYSQL_DATABASE" -e "SELECT 1"'],
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=10).returncode == 0:
                break
            if time.monotonic() > deadline:
                raise TimeoutError("MySQL did not finish initialization")
            time.sleep(2)
        binding = subprocess.check_output([docker, "port", cid, "3306/tcp"], text=True).strip()
        host, port = binding.rsplit(":", 1)
        if host != "127.0.0.1" or not port.isdigit() or int(port) == 3306:
            raise ValueError("Expected an isolated loopback port")
        with tempfile.TemporaryDirectory(prefix="quotahub-it-") as folder:
            (Path(folder) / ".scope").write_text(name, encoding="utf-8")
            test_env = dict(os.environ, SC_DB_NAME=name, SC_DB_PORT=port, SC_DB_USER=user,
                            SC_DB_PASS=password, SC_STORAGE=folder)
            subprocess.run([maven, "-B", "-ntp", "-Pmysql-it", "-pl", "mysql-it", "-am",
                            "clean", "verify"], cwd=ROOT, env=test_env, check=True)
    finally:
        # Restrict cleanup to this run's isolated container, including its anonymous data volume.
        clean = subprocess.run([docker, "rm", "--force", "--volumes", cid])
        if clean.returncode and sys.exc_info()[0] is None:
            clean.check_returncode()


if __name__ == "__main__":
    main()
