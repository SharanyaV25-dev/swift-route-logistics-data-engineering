"""Source files -> Bronze: copy each file unchanged and record a manifest.

Bronze never transforms data. If something goes wrong downstream we can
always reprocess from an exact copy of what the source sent.
Plain Python (no Spark): copying files does not need a cluster.
"""
import csv
import json
import re
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Iterable, List

SOURCE_SUFFIX = "_messy"


def table_name_for(file: Path) -> str:
    """'loads_messy.csv' -> 'loads'."""
    name = re.sub(f"{SOURCE_SUFFIX}$", "", file.stem.lower().strip())
    return re.sub(r"\W+", "_", name)


def _read_header_and_count(file: Path):
    with file.open(encoding="utf-8-sig", newline="") as f:
        reader = csv.reader(f)
        header = next(reader, [])
        return header, sum(1 for _ in reader)


def land_source_files(source_dir: Path, bronze_dir: Path, expected_tables: Iterable[str]) -> List[Dict]:
    """Copy every `<table>_messy.csv` into bronze/<table>/ and write a manifest.

    Raises if the folder is missing or an expected table has no file, so a
    broken extract stops the pipeline instead of exiting "successfully".
    """
    files = sorted(Path(source_dir).glob(f"*{SOURCE_SUFFIX}.csv"))
    if not files:
        raise FileNotFoundError(f"No *{SOURCE_SUFFIX}.csv files in {source_dir}")

    missing = set(expected_tables) - {table_name_for(f) for f in files}
    if missing:
        raise FileNotFoundError(f"Missing source files for tables: {sorted(missing)}")

    manifest_dir = Path(bronze_dir) / "_manifests"
    manifest_dir.mkdir(parents=True, exist_ok=True)
    manifests = []
    for src in files:
        table = table_name_for(src)
        dest_dir = Path(bronze_dir) / table
        dest_dir.mkdir(parents=True, exist_ok=True)
        dest = dest_dir / src.name
        shutil.copy2(src, dest)

        header, rows = _read_header_and_count(src)
        manifest = {
            "table_name": table,
            "source_file": src.name,
            "bronze_file": str(dest),
            "ingested_at_utc": datetime.now(timezone.utc).isoformat(),
            "size_bytes": src.stat().st_size,
            "row_count": rows,
            "columns": header,
        }
        (manifest_dir / f"{table}.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        manifests.append(manifest)
    return manifests
