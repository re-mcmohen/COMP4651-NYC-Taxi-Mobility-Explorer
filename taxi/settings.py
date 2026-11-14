"""All local mutable paths are rooted in the project, independent of cwd."""
import json
import os
from pathlib import Path
from taxi.windows_paths import native_root

ROOT = Path(__file__).resolve().parents[1]
NATIVE_ROOT = native_root(ROOT)


def local_environment():
    for part in (".runtime/tmp", ".runtime/logs", "data/spark", ".cache"):
        (ROOT / part).mkdir(parents=True, exist_ok=True)
    os.environ["TMP"] = os.environ["TEMP"] = str(NATIVE_ROOT / ".runtime/tmp")
    os.environ["TMPDIR"] = str(NATIVE_ROOT / ".runtime/tmp")
    os.environ["PIP_CACHE_DIR"] = str(ROOT / ".cache/pip")
    os.environ["XDG_CACHE_HOME"] = str(ROOT / ".cache")
    os.environ["PYTHONDONTWRITEBYTECODE"] = "1"
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    java = NATIVE_ROOT / ".runtime/java"
    if os.name == "nt" and java.exists():
        os.environ["JAVA_HOME"] = str(java)
        os.environ["PATH"] = str(java / "bin") + os.pathsep + os.environ["PATH"]
    hadoop = NATIVE_ROOT / ".runtime/hadoop"
    if os.name == "nt" and hadoop.exists():
        os.environ["HADOOP_HOME"] = str(hadoop)
        os.environ["PATH"] = str(hadoop / "bin") + os.pathsep + os.environ["PATH"]
    os.environ["MPLCONFIGDIR"] = str(ROOT / ".cache/matplotlib")
    (ROOT / ".cache/proj").mkdir(parents=True,exist_ok=True)
    os.environ["PROJ_USER_WRITABLE_DIRECTORY"] = str(NATIVE_ROOT / ".cache/proj")
    os.environ["PROJ_NETWORK"] = "OFF"


local_environment()
try:
    from dotenv import load_dotenv
    load_dotenv(ROOT / ".env", override=False)
except ImportError:
    pass


def project_config():
    return json.loads((ROOT / "config/project.json").read_text(encoding="utf-8"))


def db_options():
    return dict(host=os.getenv("PGHOST", "127.0.0.1"), port=int(os.getenv("PGPORT", "55432")),
                dbname=os.getenv("PGDATABASE", "taxi"), user=os.getenv("PGUSER", "taxi"),
                password=os.environ["PGPASSWORD"], connect_timeout=10)


def jdbc_config():
    d = db_options()
    return f"jdbc:postgresql://{d['host']}:{d['port']}/{d['dbname']}", {
        "user": d["user"], "password": d["password"], "driver": "org.postgresql.Driver",
        "batchsize": str(project_config()["jdbc_batch_size"]), "reWriteBatchedInserts": "true"}
