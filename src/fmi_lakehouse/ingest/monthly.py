"""Fetch the months missing from the Unity Catalog volume, and upload them: the job's first task.

Run on Databricks, where ``opendata.fmi.fi`` is reachable, so the job keeps itself
current: each run downloads every complete month from FIRST_MONTH up to last month that
the volume's manifest doesn't list yet (normally just last month), then uploads the new
files and the manifest with the incremental upload (manifest last). Bronze and silver
then load only what's new.

The job's local disk starts empty on every run, so what's already there is decided by
the volume's manifest, not by local files: it is copied into a scratch directory, the
missing months are downloaded next to it, and the upload sends only rows whose path and
checksum the volume doesn't have. Each month is uploaded as soon as it's downloaded, so a
catch-up over several months that fails part way keeps the months it finished.

The station list is not refreshed here: a new station list changes every month's silver
input, which would re-merge all months. Refresh it deliberately with
``python -m fmi_lakehouse.ingest.stations`` and the upload.

    python -m fmi_lakehouse.ingest.monthly --volume /Volumes/workspace/fmi_weather/raw
"""

from __future__ import annotations

import argparse
import functools
import tempfile
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

from fmi_lakehouse.ingest import manifest, observations, upload

FIRST_MONTH = observations.Month(2016, 1)
# A month is only taken once FMI has data up to its last hour, so a month the archive
# is still filling in fails the run (nothing is uploaded) rather than being kept as
# complete; the next run tries it again.
INGEST = functools.partial(observations.ingest_month, through_last_hour=True)


def last_complete_month(now: datetime) -> observations.Month:
    """The month before the one now is in (UTC). now must be timezone-aware."""
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    now = now.astimezone(UTC)
    if now.month == 1:
        return observations.Month(now.year - 1, 12)
    return observations.Month(now.year, now.month - 1)


def missing_months(
    remote: bytes | None, first: observations.Month, last: observations.Month
) -> list[observations.Month]:
    """Months from first to last that the volume's manifest doesn't list."""
    there: set[str] = set()
    if remote is not None:
        there = {
            r.partition
            for r in manifest.parse(remote.decode("utf-8"))
            if r.dataset == observations.DATASET
        }
    months = observations.month_range(f"{first}:{last}") if first <= last else []
    return [m for m in months if str(m) not in there]


def refresh(
    files: upload.Files,
    volume: upload.Volume,
    work_dir: Path,
    *,
    now: datetime | None = None,
    first: observations.Month = FIRST_MONTH,
    ingest: Callable[[Path, observations.Month], object] = INGEST,
) -> tuple[list[observations.Month], list[str]]:
    """Download the missing months into work_dir, uploading each one as soon as it's there.

    Returns (months, uploaded paths).
    """
    remote = upload.remote_manifest(files, volume)
    if remote is None:
        raise FileNotFoundError(
            f"no manifest in {volume.path}: load the history first (ingest + upload)"
        )
    manifest.write_atomic(work_dir / manifest.MANIFEST_NAME, remote)
    months = missing_months(remote, first, last_complete_month(now or datetime.now(UTC)))
    uploaded: list[str] = []
    for month in months:
        ingest(work_dir, month)
        uploaded += upload.upload(work_dir, files, volume)
    return months, uploaded


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--volume", default=upload.DEFAULT_VOLUME, help="/Volumes/<c>/<s>/<v>")
    args = parser.parse_args(argv)

    from databricks.sdk import WorkspaceClient

    volume = upload.Volume.parse(args.volume)
    client = WorkspaceClient()
    with tempfile.TemporaryDirectory() as tmp:
        months, uploaded = refresh(client.files, volume, Path(tmp))
    if not months:
        print("nothing new: every complete month is already in the volume")
    else:
        print(f"downloaded {', '.join(map(str, months))}; uploaded {len(uploaded)} files")


if __name__ == "__main__":
    main()
