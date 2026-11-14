"""Project-local portable Windows dependencies. No global installs or services."""
import json
import os
import secrets
import shutil
import subprocess
import sys
import urllib.request
import venv
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from taxi.settings import local_environment
from scripts.download_data import download

ASSETS = {
    "java.zip": ("https://github.com/adoptium/temurin17-binaries/releases/download/jdk-17.0.17%2B10/OpenJDK17U-jdk_x64_windows_hotspot_17.0.17_10.zip", "dcf0064efec7e515a5e3b56e7532f1a1c125510303c6c9e60af8878e3f7347fe"),
    "postgres.zip": ("https://get.enterprisedb.com/postgresql/postgresql-17.7-1-windows-x64-binaries.zip", "2aacc055d9bac49763ac0164759c13866bc0235123d7ffdbb6a6aaa20dc25d9a"),
    "postgis.zip": ("https://download.osgeo.org/postgis/windows/pg17/postgis-bundle-pg17-3.6.2x64.zip", "7ba180ee2a352987b9a2f194673652c59483b55852295ccf401dceccd8765425"),
    "postgresql-42.7.8.jar": ("https://repo.maven.apache.org/maven2/org/postgresql/postgresql/42.7.8/postgresql-42.7.8.jar", "2a32a9dcbc42d67a50ad3a0de5efd102c8d2be46720045f2cbd6689f160ab7c7"),
    "winutils.exe": ("https://raw.githubusercontent.com/cdarlint/winutils/7386986d5d8a079b5cd4464f4599766dd27e7d13/hadoop-3.3.6/bin/winutils.exe", "496a591eb1e67df2a620f710d529ba6ddfe1c19149e6647cc4e320bb0efd8553"),
    "hadoop.dll": ("https://raw.githubusercontent.com/cdarlint/winutils/7386986d5d8a079b5cd4464f4599766dd27e7d13/hadoop-3.3.6/bin/hadoop.dll", "d7ab36a68518748cef142be2da5069b4c763c2cd764c1d2e6ac48c7200405be3"),
}


def main():
    if sys.platform != "win32":
        raise SystemExit("Use Docker Compose on Linux, or install requirements-etl.txt + Java 17.")
    local_environment()
    runtime = ROOT / ".runtime"
    records = []
    for name, (url, digest) in ASSETS.items():
        records.append(download(url, runtime / "downloads" / name, digest))
    (runtime / "hadoop/bin").mkdir(parents=True,exist_ok=True)
    for name in ("winutils.exe", "hadoop.dll"):
        shutil.copy2(runtime / "downloads" / name, runtime / "hadoop/bin" / name)
    if not (runtime / "java/bin/java.exe").exists():
        with zipfile.ZipFile(runtime / "downloads/java.zip") as archive:
            archive.extractall(runtime / "java-unpack")
        source = next((runtime / "java-unpack").iterdir())
        shutil.move(str(source), str(runtime / "java"))
    if not (runtime / "pgsql/bin/postgres.exe").exists():
        with zipfile.ZipFile(runtime / "downloads/postgres.zip") as archive:
            # Skip bundled pgAdmin: only the database runtime is needed.
            for member in archive.infolist():
                if member.filename.startswith(("pgsql/bin/", "pgsql/lib/", "pgsql/share/")):
                    archive.extract(member, runtime)
    if not (runtime / "pgsql/share/extension/postgis.control").exists():
        with zipfile.ZipFile(runtime / "downloads/postgis.zip") as archive:
            for member in archive.infolist():
                parts = Path(member.filename).parts
                for i, part in enumerate(parts):
                    if part in {"bin", "lib", "share"}:
                        target = runtime / "pgsql" / Path(*parts[i:])
                        if not member.is_dir():
                            target.parent.mkdir(parents=True, exist_ok=True)
                            with archive.open(member) as source, target.open("wb") as out:
                                shutil.copyfileobj(source, out)
                        break
    (runtime / "manifest.json").write_text(json.dumps(records, indent=2), encoding="utf-8")
    envfile = ROOT / ".env"
    if not envfile.exists():
        envfile.write_text((ROOT / ".env.example").read_text().replace("change-me-before-use", secrets.token_hex(24)), encoding="utf-8")
    py = ROOT / ".venv/Scripts/python.exe"
    if not py.exists():
        venv.create(ROOT / ".venv", with_pip=True)
    subprocess.run([str(py), "-m", "pip", "install", "-r", str(ROOT / "requirements-etl.txt")], check=True, cwd=ROOT)
    print("Portable runtimes ready. Next: .\\scripts\\taxi.ps1 setup")


if __name__ == "__main__":
    main()
