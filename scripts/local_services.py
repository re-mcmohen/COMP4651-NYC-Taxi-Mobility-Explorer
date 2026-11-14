"""Manage only the portable PostgreSQL instance belonging to this project."""
import argparse
import os
import subprocess
import sys
from pathlib import Path
from taxi.settings import ROOT, NATIVE_ROOT, db_options


def pg(action):
    opts = db_options()
    if opts["host"] not in ("127.0.0.1", "localhost"):
        raise ValueError("Portable service commands require a local PGHOST")
    binaries = NATIVE_ROOT / ".runtime/pgsql/bin"
    data = NATIVE_ROOT / "data/postgres"
    data.mkdir(parents=True, exist_ok=True)
    ctl = binaries / "pg_ctl.exe"
    env = os.environ | {"PGPASSWORD": opts["password"]}
    flags = {"creationflags": subprocess.CREATE_NO_WINDOW} if sys.platform == "win32" else {}

    def execute(args, check=True):
        return subprocess.run([str(a) for a in args], cwd=NATIVE_ROOT, env=env, check=check)

    if action == "start":
        if not (data / "PG_VERSION").exists():
            pw = NATIVE_ROOT / ".runtime/tmp/pg-password"
            pw.write_text(opts["password"], encoding="utf-8")
            try:
                execute([binaries / "initdb.exe", "-D", data, "-U", opts["user"], "--pwfile", pw,
                         "--auth=scram-sha-256", "--encoding=UTF8", "--locale=C"])
            finally:
                pw.unlink(missing_ok=True)
        state = subprocess.run([str(ctl), "-D", str(data), "status"], capture_output=True, **flags)
        if state.returncode != 0:
            execute([ctl, "-D", data, "-l", NATIVE_ROOT / ".runtime/logs/postgres.log", "-o",
                     f"-p {opts['port']} -h 127.0.0.1", "-w", "start"])
        import psycopg
        from psycopg import sql
        with psycopg.connect(**(opts | {"dbname": "postgres"}), autocommit=True) as conn:
            if not conn.execute("SELECT 1 FROM pg_database WHERE datname=%s", (opts["dbname"],)).fetchone():
                conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(opts["dbname"])))
    elif action == "stop":
        execute([ctl, "-D", data, "-m", "fast", "-w", "stop"], check=False)
    elif action == "status":
        execute([ctl, "-D", data, "status"], check=False)


def ui(action):
    import json
    pidfile = ROOT / ".runtime/app.json"
    if action == "start":
        import urllib.request
        try:
            if urllib.request.urlopen("http://127.0.0.1:8501/_stcore/health", timeout=2).status == 200:
                print("Port 8501 is already serving Streamlit.")
                return
        except OSError:
            pass
        with (ROOT / ".runtime/logs/streamlit.log").open("ab") as logfile:
            flags = {"creationflags": subprocess.CREATE_NO_WINDOW} if sys.platform == "win32" else {"start_new_session": True}
            proc = subprocess.Popen([sys.executable, "-m", "streamlit", "run", str(ROOT / "app/Home.py"),
                                     "--server.address=127.0.0.1", "--server.port=8501", "--server.headless=true",
                                     "--browser.gatherUsageStats=false"], cwd=ROOT, stdout=logfile, stderr=logfile, **flags)
        pidfile.write_text(json.dumps({"pid": proc.pid, "root": str(ROOT)}), encoding="utf-8")
        print("Application starting: http://127.0.0.1:8501")
    else:
        if pidfile.exists():
            import psutil
            metadata = json.loads(pidfile.read_text())
            try:
                proc = psutil.Process(metadata["pid"])
                if str(ROOT / "app/Home.py") in proc.cmdline():
                    proc.terminate()
                    proc.wait(timeout=15)
            except psutil.NoSuchProcess:
                pass
            pidfile.unlink()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("service", choices=["db", "app"])
    parser.add_argument("action", choices=["start", "stop", "status"])
    args = parser.parse_args()
    (pg if args.service == "db" else ui)(args.action)
