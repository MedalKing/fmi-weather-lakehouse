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
