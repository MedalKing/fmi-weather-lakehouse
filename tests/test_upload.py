import io
from pathlib import Path

import pytest
from databricks.sdk.errors import NotFound

from fmi_lakehouse.ingest import manifest, upload

VOLUME = upload.Volume.parse("/Volumes/workspace/fmi_weather/raw")


class FakeFiles:
    """An in-memory Files API: path -> bytes, recording the order of uploads."""

    def __init__(self) -> None:
        self.store: dict[str, bytes] = {}
        self.uploads: list[str] = []
        self.fail_on: str | None = None

    def upload(self, file_path: str, contents, *, overwrite: bool | None = None) -> None:  # noqa: ANN001
        if self.fail_on and file_path.endswith(self.fail_on):
            raise ConnectionError("upload interrupted")
        assert overwrite
        self.store[file_path] = contents.read()
        self.uploads.append(file_path.removeprefix(VOLUME.path + "/"))

    def download(self, file_path: str):  # noqa: ANN201
        if file_path not in self.store:
            raise NotFound(f"{file_path} not found")

        class Response:
            contents = io.BytesIO(self.store[file_path])

        return Response()


def add(raw: Path, rel: str, data: bytes, partition: str) -> None:
    path = raw / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    row = manifest.ManifestRow(
        dataset="observations_hourly",
        partition=partition,
        url="https://example.invalid/",
        path=rel,
        rows=1,
        sha256=manifest.sha256_of(path),
        fetched_at="2026-12-01T00:00:00Z",
    )
    manifest.upsert(raw / manifest.MANIFEST_NAME, row)


@pytest.fixture
def raw(tmp_path: Path) -> Path:
    raw = tmp_path / "raw"
    add(raw, "observations_hourly/2025-06.xml.gz", b"june", "2025-06")
    add(raw, "observations_hourly/2025-07.xml.gz", b"july", "2025-07")
    return raw


def test_first_upload_sends_everything_manifest_last(raw: Path) -> None:
    files = FakeFiles()
    uploaded = upload.upload(raw, files, VOLUME)
    assert files.uploads == [
        "observations_hourly/2025-06.xml.gz",
        "observations_hourly/2025-07.xml.gz",
        "manifest.csv",
    ]
    assert uploaded == files.uploads
    assert files.store[f"{VOLUME.path}/observations_hourly/2025-06.xml.gz"] == b"june"
    assert files.store[f"{VOLUME.path}/manifest.csv"] == (raw / "manifest.csv").read_bytes()


def test_a_rerun_uploads_nothing(raw: Path) -> None:
    files = FakeFiles()
    upload.upload(raw, files, VOLUME)
    files.uploads.clear()
    assert upload.upload(raw, files, VOLUME) == []
    assert files.uploads == []


def test_only_new_and_changed_files_are_uploaded(raw: Path) -> None:
    files = FakeFiles()
    upload.upload(raw, files, VOLUME)
    files.uploads.clear()
    add(raw, "observations_hourly/2025-07.xml.gz", b"july, downloaded again", "2025-07")
    add(raw, "observations_hourly/2025-08.xml.gz", b"august", "2025-08")
    upload.upload(raw, files, VOLUME)
    assert files.uploads == [
        "observations_hourly/2025-07.xml.gz",
        "observations_hourly/2025-08.xml.gz",
        "manifest.csv",
    ]


def test_an_interrupted_upload_is_finished_by_the_next_run(raw: Path) -> None:
    files = FakeFiles()
    files.fail_on = "2025-07.xml.gz"
    with pytest.raises(ConnectionError):
        upload.upload(raw, files, VOLUME)
    # The manifest wasn't uploaded, so the volume has no manifest describing July.
    assert f"{VOLUME.path}/manifest.csv" not in files.store
    files.fail_on = None
    files.uploads.clear()
    upload.upload(raw, files, VOLUME)
    assert "observations_hourly/2025-07.xml.gz" in files.uploads
    assert files.uploads[-1] == "manifest.csv"


def test_dry_run_uploads_nothing(raw: Path) -> None:
    files = FakeFiles()
    assert len(upload.upload(raw, files, VOLUME, dry_run=True)) == 3
    assert files.store == {}


def test_a_corrupt_local_file_is_not_uploaded(raw: Path) -> None:
    (raw / "observations_hourly/2025-06.xml.gz").write_bytes(b"truncated")
    files = FakeFiles()
    with pytest.raises(ValueError, match="checksum doesn't match"):
        upload.upload(raw, files, VOLUME)
    assert files.store == {}


def test_missing_local_manifest_fails(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="no manifest"):
        upload.upload(tmp_path, FakeFiles(), VOLUME)


def test_volume_paths() -> None:
    assert (VOLUME.catalog, VOLUME.schema, VOLUME.name) == ("workspace", "fmi_weather", "raw")
    assert VOLUME.full_name == "workspace.fmi_weather.raw"
    with pytest.raises(ValueError, match="not a volume path"):
        upload.Volume.parse("/tmp/raw")
