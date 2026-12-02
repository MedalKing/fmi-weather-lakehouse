import os

import pytest

from fmi_lakehouse.transforms.paths import is_path, location


@pytest.mark.parametrize(
    "target",
    [
        "/Volumes/workspace/fmi_weather/raw",
        "/tmp/delta/bronze",
        "dbfs:/tmp/bronze",
        "file:/tmp/bronze",
        "s3://bucket/bronze",
        "abfss://container@account.dfs.core.windows.net/bronze",
    ],
)
def test_absolute_paths_and_uris_are_unchanged(target: str) -> None:
    assert location(target) == target


def test_relative_paths_become_absolute(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:  # noqa: ANN001
    monkeypatch.chdir(tmp_path)
    assert location("data/delta/bronze") == os.path.join(str(tmp_path), "data/delta/bronze")
    # A colon in a relative path is not a URI scheme.
    assert location("run:2025-06/bronze") == os.path.join(str(tmp_path), "run:2025-06/bronze")


def test_paths_and_table_names() -> None:
    assert is_path("data/delta/bronze") and is_path("/Volumes/workspace/fmi_weather/raw")
    assert not is_path("workspace.fmi_weather.bronze")
