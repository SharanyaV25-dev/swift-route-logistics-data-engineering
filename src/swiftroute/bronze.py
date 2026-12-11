"""Landing batch -> Bronze: copy each file unchanged and record a manifest.

Bronze never transforms data. Each batch keeps its own folder,
bronze/<table>/batch_id=<id>/, so any batch can be reprocessed from an exact
copy of what the source sent, and landing the same batch twice just
overwrites the same files (idempotent).
Plain Python (no Spark): copying files does not need a cluster.
"""
import csv
import json
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Iterable, List


def batch_id_of(batch_dir: Path) -> str:
    """'.../batch_id=2026-10-01' -> '2026-10-01'."""
    name = Path(batch_dir).name
    if not name.startswith("batch_id="):
        raise ValueError(f"Not a batch folder: {batch_dir}")
    return name.split("=", 1)[1]


def list_batches(landing_dir: Path) -> List[Path]:
    """Batch folders in processing order (batch ids sort as dates)."""
    return sorted(Path(landing_dir).glob("batch_id=*"))


def _read_header_and_count(file: Path):
    with file.open(encoding="utf-8-sig", newline="") as f:
        reader = csv.reader(f)
        header = next(reader, [])
        return header, sum(1 for _ in reader)


def land_batch(batch_dir: Path, bronze_dir: Path, expected_tables: Iterable[str]) -> List[Dict]:
    """Copy every `<table>.csv` of one batch into bronze/<table>/batch_id=<id>/.

    Raises if an expected table has no file or a file has no header: a
    missing extract must stop the run. A header-only file is a valid empty
    batch (nothing changed in that table today).
    """
    batch_id = batch_id_of(batch_dir)
    files = {f.stem: f for f in sorted(Path(batch_dir).glob("*.csv")) if not f.name.startswith("_")}
    missing = set(expected_tables) - set(files)
    if missing:
        raise FileNotFoundError(f"Batch {batch_id} is missing files for: {sorted(missing)}")

    manifest_dir = Path(bronze_dir) / "_manifests" / f"batch_id={batch_id}"
    manifest_dir.mkdir(parents=True, exist_ok=True)
    manifests = []
    for table, src in files.items():
        header, rows = _read_header_and_count(src)
        if not header:
            raise ValueError(f"{src} has no header row: the extract is broken, not empty")
        dest_dir = Path(bronze_dir) / table / f"batch_id={batch_id}"
        dest_dir.mkdir(parents=True, exist_ok=True)
        # copyfile, not copy2: copying permissions/timestamps fails on some mounts (e.g. Databricks Volumes)
        shutil.copyfile(src, dest_dir / src.name)

        manifest = {
            "batch_id": batch_id,
            "table_name": table,
            "source_file": str(src),
            "ingested_at_utc": datetime.now(timezone.utc).isoformat(),
            "size_bytes": src.stat().st_size,
            "row_count": rows,
            "columns": header,
        }
        (manifest_dir / f"{table}.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        manifests.append(manifest)
    return manifests
