from datetime import UTC, datetime
from pathlib import Path

import pytest
from test_upload import VOLUME, FakeFiles

from fmi_lakehouse.ingest import manifest, monthly, observations, upload

Month = observations.Month


def fake_ingest(downloaded: list[Month]):  # noqa: ANN201
    """An ingest_month stand-in: writes a small file and its manifest row."""

    def ingest(out_dir: Path, month: Month) -> None:
        path = observations.month_path(out_dir, month)
        manifest.write_atomic(path, f"data for {month}".encode())
        manifest.upsert(
            out_dir / manifest.MANIFEST_NAME,
            manifest.ManifestRow(
                dataset=observations.DATASET,
                partition=str(month),
                url="https://example.invalid/",
                path=path.relative_to(out_dir).as_posix(),
                rows=1,
                sha256=manifest.sha256_of(path),
                fetched_at="2026-12-03T06:00:00Z",
            ),
        )
        downloaded.append(month)

    return ingest


def volume_with(files: FakeFiles, tmp_path: Path, months: list[Month]) -> None:
    """A volume that already holds these months (uploaded the normal way)."""
    seed = tmp_path / "seed"
    ingest = fake_ingest([])
    for m in months:
        ingest(seed, m)
    upload.upload(seed, files, VOLUME)


def test_last_complete_month() -> None:
    assert monthly.last_complete_month(datetime(2026, 12, 3, tzinfo=UTC)) == Month(2026, 11)
    assert monthly.last_complete_month(datetime(2027, 1, 1, tzinfo=UTC)) == Month(2026, 12)


def test_downloads_only_missing_months_and_uploads_them(tmp_path: Path) -> None:
    files = FakeFiles()
    volume_with(files, tmp_path, [Month(2025, 10), Month(2025, 11)])
    files.uploads.clear()
    downloaded: list[Month] = []
    months, uploaded = monthly.refresh(
        files,
        VOLUME,
        tmp_path / "work",
        now=datetime(2026, 2, 3, tzinfo=UTC),
        first=Month(2025, 10),
        ingest=fake_ingest(downloaded),
    )
    assert months == downloaded == [Month(2025, 12), Month(2026, 1)]
    assert uploaded == [
        "observations_hourly/2025-12.xml.gz",
        "observations_hourly/2026-01.xml.gz",
        "manifest.csv",
    ]
    # The volume's manifest now lists all four months, the earlier ones unchanged.
    remote = manifest.parse(files.store[f"{VOLUME.path}/manifest.csv"].decode())
    assert [r.partition for r in remote] == ["2025-10", "2025-11", "2025-12", "2026-01"]


def test_nothing_new_downloads_and_uploads_nothing(tmp_path: Path) -> None:
    files = FakeFiles()
    volume_with(files, tmp_path, [Month(2025, 12)])
    files.uploads.clear()
    downloaded: list[Month] = []
    months, uploaded = monthly.refresh(
        files,
        VOLUME,
        tmp_path / "work",
        now=datetime(2026, 1, 3, tzinfo=UTC),
        first=Month(2025, 12),
        ingest=fake_ingest(downloaded),
    )
    assert (months, uploaded, downloaded, files.uploads) == ([], [], [], [])


def test_an_empty_volume_is_an_error(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="load the history first"):
        monthly.refresh(FakeFiles(), VOLUME, tmp_path, now=datetime(2026, 1, 3, tzinfo=UTC))
