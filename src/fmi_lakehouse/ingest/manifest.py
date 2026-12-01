"""A CSV manifest of downloaded raw files, one row per (dataset, partition).

Writing a row for an existing (dataset, partition) replaces it, so re-running a download
never duplicates rows.
"""

from __future__ import annotations

import csv
import hashlib
import os
from dataclasses import asdict, dataclass, fields
from pathlib import Path

MANIFEST_NAME = "manifest.csv"


@dataclass(frozen=True)
class ManifestRow:
    dataset: str  # e.g. "stations" or "observations_hourly"
    partition: str  # e.g. "network-121" or "2025-06"
    url: str
    path: str  # relative to the manifest's directory
    rows: int
    sha256: str
    fetched_at: str  # ISO 8601, UTC


FIELDS = [f.name for f in fields(ManifestRow)]


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def read(manifest: Path) -> list[ManifestRow]:
    if not manifest.exists():
        return []
    with manifest.open(newline="", encoding="utf-8") as fh:
        return [ManifestRow(**{**row, "rows": int(row["rows"])}) for row in csv.DictReader(fh)]


def upsert(manifest: Path, new: ManifestRow) -> None:
    """Insert or replace the row for new.dataset/new.partition, keeping rows sorted."""
    rows = {(r.dataset, r.partition): r for r in read(manifest)}
    rows[(new.dataset, new.partition)] = new
    manifest.parent.mkdir(parents=True, exist_ok=True)
    tmp = manifest.with_suffix(".csv.tmp")
    with tmp.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=FIELDS, lineterminator="\n")
        writer.writeheader()
        for key in sorted(rows):
            writer.writerow(asdict(rows[key]))
    os.replace(tmp, manifest)


def find(manifest: Path, dataset: str, partition: str) -> ManifestRow | None:
    return next(
        (r for r in read(manifest) if r.dataset == dataset and r.partition == partition), None
    )
