"""Land one day's event logs in the raw lake, the way an upstream log shipper would.

Copies data/outbox/events/ingest_date=<day>/ to data/raw/events/ingest_date=<day>/ and then writes
a _SUCCESS marker, which tells downstream jobs the partition is complete.

Safe to re-run: the partition is written to a temporary folder first and swapped in whole, so a
reader never sees half a partition and landing the same day twice gives the same result.

Usage: python scripts/land_partition.py 2026-10-15 [--data-dir data]
"""
import argparse
import os
import shutil
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def land(day: str, data_dir: str | os.PathLike | None = None) -> int:
    """Land one partition and return how many files it holds."""
    data_dir = Path(data_dir or os.environ.get("LUMEN_DATA_DIR", ROOT / "data"))
    source = data_dir / "outbox" / "events" / f"ingest_date={day}"
    target = data_dir / "raw" / "events" / f"ingest_date={day}"
    if not source.is_dir():
        raise FileNotFoundError(f"No logs were delivered for {day} (looked in {source})")

    # staging lives outside raw/events so readers globbing raw/events never see a partial copy
    work = data_dir / "raw" / "_landing"
    work.mkdir(parents=True, exist_ok=True)
    target.parent.mkdir(parents=True, exist_ok=True)
    staging = work / f"{target.name}.new"
    shutil.rmtree(staging, ignore_errors=True)
    shutil.copytree(source, staging)
    (staging / "_SUCCESS").touch()

    old = work / f"{target.name}.old"
    shutil.rmtree(old, ignore_errors=True)
    if target.exists():
        target.rename(old)
    staging.rename(target)
    shutil.rmtree(old, ignore_errors=True)
    return sum(1 for f in target.glob("*.parquet"))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("day", help="ingest date, YYYY-MM-DD")
    parser.add_argument("--data-dir", default=None)
    args = parser.parse_args()
    files = land(args.day, args.data_dir)
    print(f"Landed {args.day}: {files} file(s)")
