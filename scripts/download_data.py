"""Download official inputs without modifying originals. Run from project root."""
import hashlib
import json
import os
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from taxi.settings import ROOT

SOURCES = {
    "yellow_tripdata_2024-01.parquet": "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet",
    "taxi_zone_lookup.csv": "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv",
    "taxi_zones.zip": "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zones.zip",
}
DIGESTS = {
    "yellow_tripdata_2024-01.parquet": "c4d59da7bbc8abaeeeb1727947ee93d9891a71acb42854bd80db1571b2030510",
    "taxi_zone_lookup.csv": "1a99e105092230f8620f301edcca7f80d3080642ff404d28ed957d3fa222c8ed",
    "taxi_zones.zip": "f6d711917bb4340f8f644d5366c51665489eb2d426dd1a4a55677721ae5adf17",
}


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def download(url, target, expected_sha=None):
    target = Path(target)
    target.parent.mkdir(parents=True, exist_ok=True)
    if not target.exists():
        partial = target.with_suffix(target.suffix + ".partial")
        print(f"Downloading {target.name}", flush=True)
        with urllib.request.urlopen(url, timeout=120) as response, partial.open("wb") as out:
            while chunk := response.read(1024 * 1024):
                out.write(chunk)
        os.replace(partial, target)
    digest = sha256(target)
    if expected_sha and digest != expected_sha:
        raise ValueError(f"Checksum mismatch: {target.name}")
    return {"url": url, "path": str(target.relative_to(ROOT)).replace("\\", "/"),
            "bytes": target.stat().st_size, "sha256": digest}


def main():
    records = [download(url, ROOT / "data/raw" / name, DIGESTS[name]) for name, url in SOURCES.items()]
    import pyarrow.parquet as pq
    parquet = pq.ParquetFile(ROOT / "data/raw/yellow_tripdata_2024-01.parquet")
    manifest = {"recorded_at": datetime.now(timezone.utc).isoformat(), "files": records,
                "raw_rows": parquet.metadata.num_rows, "schema": str(parquet.schema_arrow),
                "source_note": "TLC provider submissions; accuracy not guaranteed. Original files unmodified."}
    (ROOT / "data/manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main()
