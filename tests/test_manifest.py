import pytest

from fmi_lakehouse.ingest import manifest
from fmi_lakehouse.ingest.manifest import ManifestRow


def row(partition: str, rows: int) -> ManifestRow:
    return ManifestRow("obs", partition, "https://example.test", f"{partition}.xml", rows, "0", "t")


def test_upsert_replaces_and_sorts(tmp_path):
    path = tmp_path / "manifest.csv"
    manifest.upsert(path, row("2025-02", 1))
    manifest.upsert(path, row("2025-01", 2))
    manifest.upsert(path, row("2025-02", 3))

    assert manifest.read(path) == [row("2025-01", 2), row("2025-02", 3)]
    assert manifest.find(path, "obs", "2025-02") == row("2025-02", 3)
    assert manifest.find(path, "obs", "2025-03") is None


def test_read_missing_manifest(tmp_path):
    assert manifest.read(tmp_path / "manifest.csv") == []


def _write_rows(args):
    path, worker = args
    for i in range(25):
        manifest.upsert(path, row(f"w{worker}-{i:02d}", i))


def test_concurrent_upserts_keep_every_row(tmp_path):
    # Each writer opens the lock file itself, so flock serialises threads like processes.
    from concurrent.futures import ThreadPoolExecutor

    path = tmp_path / "manifest.csv"
    with ThreadPoolExecutor(4) as pool:
        list(pool.map(_write_rows, [(path, w) for w in range(4)]))

    assert len(manifest.read(path)) == 100
    assert sorted(p.name for p in tmp_path.iterdir()) == [".manifest.csv.lock", "manifest.csv"]


def test_write_atomic_cleans_up_on_failure(tmp_path, monkeypatch):
    target = tmp_path / "f.bin"
    manifest.write_atomic(target, b"old")

    def boom(src, dst):
        raise OSError("disk full")

    monkeypatch.setattr(manifest.os, "replace", boom)
    with pytest.raises(OSError):
        manifest.write_atomic(target, b"new")
    assert target.read_bytes() == b"old"
    assert [p.name for p in tmp_path.iterdir()] == ["f.bin"]
    assert target.stat().st_mode & 0o777 == 0o644
