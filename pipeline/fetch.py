"""Download TLC yellow taxi parquet files with resume, size check and sha256 manifest.

Usage: python -m pipeline.fetch --months 2024-01..2024-12
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

try:
    import truststore

    truststore.inject_into_ssl()
except Exception:  # pragma: no cover
    pass
import requests

from .config import RAW_DIR, RESULTS, ROOT, parse_months
from .hashing import sha256

BASE = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{m}.parquet"
ZONES_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
MANIFEST = ROOT / "data" / "raw" / "manifest.json"
# SHA-256 of the files the published results were produced from (computed from the files on the author's PC).
EXPECTED = RESULTS / "raw_sha256.json"


def download(url: str, dest: Path, retries: int = 4) -> dict:
    """Download with HTTP Range resume. Verifies final size against Content-Length."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    part = dest.with_suffix(dest.suffix + ".part")
    head = requests.head(url, allow_redirects=True, timeout=30,
                         headers={"Accept-Encoding": "identity"})
    head.raise_for_status()
    total = int(head.headers["Content-Length"])
    if dest.exists() and dest.stat().st_size == total:
        return {"url": url, "bytes": total, "sha256": sha256(dest), "status": "cached"}
    for attempt in range(retries):
        have = part.stat().st_size if part.exists() else 0
        headers = {"Accept-Encoding": "identity"}
        if have:
            headers["Range"] = f"bytes={have}-"
        try:
            with requests.get(url, headers=headers, stream=True, timeout=60) as r:
                if r.status_code == 200 and have:  # server ignored Range
                    have = 0
                    part.unlink()
                r.raise_for_status()
                with open(part, "ab" if have else "wb") as f:
                    for chunk in r.iter_content(1 << 20):
                        f.write(chunk)
            if part.stat().st_size == total:
                part.replace(dest)
                return {"url": url, "bytes": total, "sha256": sha256(dest),
                        "status": "downloaded" if not have else "resumed"}
            print(f"size mismatch {part.stat().st_size} != {total}, retry", file=sys.stderr)
        except requests.RequestException as e:
            print(f"attempt {attempt + 1} failed: {e}", file=sys.stderr)
            time.sleep(2 * (attempt + 1))
    raise RuntimeError(f"could not download {url}")


def check_expected(name: str, info: dict, expected: dict) -> bool:
    """True if the file matches the hash the published results were built from (or no hash is recorded)."""
    want = expected.get(name)
    if want is None or want == info["sha256"]:
        return True
    print(f"WARNING {name}: sha256 {info['sha256'][:12]}... differs from the {want[:12]}... the published results used. "
          f"The publisher may have re-issued the file, so numbers can differ slightly.", file=sys.stderr)
    return False


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--months", default="2024-01..2024-12")
    args = ap.parse_args()
    expected = json.loads(EXPECTED.read_text()) if EXPECTED.exists() else {}
    mismatches = []
    manifest = json.loads(MANIFEST.read_text()) if MANIFEST.exists() else {}
    zones = RAW_DIR / "taxi_zone_lookup.csv"
    manifest["taxi_zone_lookup.csv"] = download(ZONES_URL, zones)
    if not check_expected("taxi_zone_lookup.csv", manifest["taxi_zone_lookup.csv"], expected):
        mismatches.append("taxi_zone_lookup.csv")
    for m in parse_months(args.months):
        dest = RAW_DIR / f"yellow_tripdata_{m}.parquet"
        info = download(BASE.format(m=m), dest)
        manifest[dest.name] = info
        if not check_expected(dest.name, info, expected):
            mismatches.append(dest.name)
        MANIFEST.write_text(json.dumps(manifest, indent=2))
        print(f"{m}: {info['status']} {info['bytes'] / 1e6:.1f} MB")
    total = sum(v["bytes"] for v in manifest.values())
    print(f"total {total / 1e6:.1f} MB in {len(manifest)} files")
    if mismatches:
        print(f"{len(mismatches)} file(s) differ from the published hashes: {mismatches}", file=sys.stderr)
        return 3
    return 0


if __name__ == "__main__":
    sys.exit(main())
