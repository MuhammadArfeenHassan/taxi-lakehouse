"""Download NYC TLC yellow and green taxi files plus the zone lookup into ./data/raw.

    python scripts/download_data.py --months 2024-01 2024-02 2024-03

Each month is roughly 50 MB for yellow and 1-2 MB for green. Source: NYC Taxi & Limousine
Commission, https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
If a link fails, download the files from that page by hand into data/raw; the names must
stay as published (yellow_tripdata_2024-01.parquet etc.).
"""

from __future__ import annotations

import argparse
import sys
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BASE = "https://d37ci6vzurychx.cloudfront.net"
ZONES = f"{BASE}/misc/taxi_zone_lookup.csv"


def fetch(url: str, dest: Path) -> bool:
    if dest.exists() and dest.stat().st_size > 0:
        print(f"  have {dest.name}")
        return True
    print(f"  downloading {dest.name} ...", flush=True)
    try:
        tmp = dest.with_suffix(dest.suffix + ".part")
        with urllib.request.urlopen(url, timeout=300) as resp, open(tmp, "wb") as out:
            while chunk := resp.read(1 << 20):
                out.write(chunk)
        tmp.replace(dest)
        return True
    except Exception as exc:  # noqa: BLE001
        print(f"  failed: {exc}")
        return False


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--months", nargs="+", default=["2024-01", "2024-02"], help="YYYY-MM")
    p.add_argument("--services", nargs="+", default=["yellow", "green"])
    p.add_argument("--dest", default=str(ROOT / "data" / "raw"))
    args = p.parse_args()

    dest = Path(args.dest)
    dest.mkdir(parents=True, exist_ok=True)
    ok = fetch(ZONES, dest / "taxi_zone_lookup.csv")
    for month in args.months:
        for service in args.services:
            name = f"{service}_tripdata_{month}.parquet"
            ok &= fetch(f"{BASE}/trip-data/{name}", dest / name)
    print("Done." if ok else "Some downloads failed; see the note at the top of this script.")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
