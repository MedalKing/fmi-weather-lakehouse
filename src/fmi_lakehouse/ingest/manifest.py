"""A CSV manifest of downloaded raw files, one row per (dataset, partition).

Writing a row for an existing (dataset, partition) replaces it, so re-running a download
never duplicates rows. Updates take an exclusive lock, so concurrent ingest processes
on the same machine don't lose each other's rows.
"""

from __future__ import annotations

import contextlib
import csv
import fcntl
import hashlib
import io
import os
import tempfile
from collections.abc import Iterator
from dataclasses import asdict, dataclass, fields
from pathlib import Path

MANIFEST_NAME = "manifest.csv"


@dataclass(frozen=True)
class ManifestRow:
    dataset: str  # e.g. "stations_raw" or "observations_hourly"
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


def write_atomic(path: Path, data: bytes) -> None:
    """Write data to path via a unique temp file in the same directory and a rename.

    Readers see the old file or the new one, never a partial write.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    try:
        os.fchmod(fd, 0o644)  # mkstemp creates 0600; data files are not secret
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
        os.replace(tmp, path)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise


@contextlib.contextmanager
def _locked(manifest: Path) -> Iterator[None]:
    manifest.parent.mkdir(parents=True, exist_ok=True)
    with open(manifest.with_name(f".{manifest.name}.lock"), "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)


def read(manifest: Path) -> list[ManifestRow]:
    if not manifest.exists():
        return []
    return parse(manifest.read_text(encoding="utf-8"))


def parse(text: str) -> list[ManifestRow]:
    """Rows of a manifest's CSV text."""
    reader = csv.DictReader(io.StringIO(text, newline=""))
    return [ManifestRow(**{**row, "rows": int(row["rows"])}) for row in reader]


def upsert(manifest: Path, new: ManifestRow) -> None:
    """Insert or replace the row for new.dataset/new.partition, keeping rows sorted."""
    with _locked(manifest):
        rows = {(r.dataset, r.partition): r for r in read(manifest)}
        rows[(new.dataset, new.partition)] = new
        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=FIELDS, lineterminator="\n")
        writer.writeheader()
        for key in sorted(rows):
            writer.writerow(asdict(rows[key]))
        write_atomic(manifest, buf.getvalue().encode("utf-8"))


def find(manifest: Path, dataset: str, partition: str) -> ManifestRow | None:
    return next(
        (r for r in read(manifest) if r.dataset == dataset and r.partition == partition), None
    )
