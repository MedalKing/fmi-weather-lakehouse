import gzip
from datetime import UTC, datetime
from pathlib import Path

import pytest

from fmi_lakehouse.ingest import manifest, observations, wfs
from fmi_lakehouse.ingest.observations import Month

FIXTURE = Path(__file__).parent / "fixtures" / "observations_hourly_sample.xml"


@pytest.fixture
def xml() -> bytes:
    return FIXTURE.read_bytes()


@pytest.fixture
def fake_fetch(xml, monkeypatch):
    calls = []

    def fetch(url):
        calls.append(url)
        return xml

    monkeypatch.setattr(wfs, "fetch", fetch)
    return calls


@pytest.mark.parametrize(
    ("month", "last_hour", "hours"),
    [
        (Month(2025, 1), datetime(2025, 1, 31, 23, tzinfo=UTC), 744),
        (Month(2024, 2), datetime(2024, 2, 29, 23, tzinfo=UTC), 696),
        (Month(2025, 12), datetime(2025, 12, 31, 23, tzinfo=UTC), 744),
    ],
)
def test_month_window(month, last_hour, hours):
    start, end = month.window()
    assert start == datetime(month.year, month.month, 1, tzinfo=UTC)
    assert end == last_hour
    assert (end - start).total_seconds() / 3600 + 1 == hours
    assert end - start < observations.MAX_SPAN


def test_month_range():
    assert observations.month_range("2025-06") == [Month(2025, 6)]
    assert [str(m) for m in observations.month_range("2025-11:2026-02")] == [
        "2025-11",
        "2025-12",
        "2026-01",
        "2026-02",
    ]
    assert len(observations.month_range("2016-01:2025-12")) == 120


@pytest.mark.parametrize("bad", ["2025-13", "2025-6", "2025", "2025-02:2025-01"])
def test_month_range_rejects(bad):
    with pytest.raises(ValueError):
        observations.month_range(bad)


def test_build_url():
    url = observations.build_url(Month(2025, 6))
    assert url.startswith(
        "https://opendata.fmi.fi/wfs?service=WFS&version=2.0.0&request=getFeature"
        "&storedquery_id=fmi::observations::weather::hourly::multipointcoverage"
        "&bbox=19.0,59.5,31.6,70.1"
        "&starttime=2025-06-01T00:00:00Z&endtime=2025-06-30T23:00:00Z&parameters=TA_PT1H_AVG,"
    )
    assert url.endswith(",WAWA_PT1H_RANK")


def test_summarize(xml):
    summary = observations.summarize(xml)
    assert summary.rows == 6  # 2 stations x 3 hours
    assert summary.fields == observations.PARAMETERS


def test_summarize_rejects_ragged_values(xml):
    ragged = xml.replace(b"1011.9 0.0", b"1011.9", 1)
    with pytest.raises(ValueError, match="values for 6 rows"):
        observations.summarize(ragged)


def test_ingest_month_writes_file_and_manifest(tmp_path, xml, fake_fetch):
    row = observations.ingest_month(tmp_path, Month(2025, 6))

    assert row.partition == "2025-06"
    assert row.rows == 6
    assert row.url == observations.build_url(Month(2025, 6))
    path = tmp_path / "observations_hourly" / "2025-06.xml.gz"
    assert gzip.decompress(path.read_bytes()) == xml
    assert manifest.read(tmp_path / "manifest.csv") == [row]


def test_ingest_month_is_resumable_and_idempotent(tmp_path, fake_fetch):
    first = observations.ingest_month(tmp_path, Month(2025, 6))
    assert observations.ingest_month(tmp_path, Month(2025, 6)) is None  # complete: skipped
    assert len(fake_fetch) == 1

    forced = observations.ingest_month(tmp_path, Month(2025, 6), force=True)
    assert len(fake_fetch) == 2
    assert forced.sha256 == first.sha256  # same bytes in, same file out
    assert manifest.read(tmp_path / "manifest.csv") == [forced]


def test_ingest_month_redownloads_a_changed_file(tmp_path, fake_fetch):
    observations.ingest_month(tmp_path, Month(2025, 6))
    (tmp_path / "observations_hourly" / "2025-06.xml.gz").write_bytes(b"truncated")

    assert observations.ingest_month(tmp_path, Month(2025, 6)) is not None
    assert len(fake_fetch) == 2


def test_ingest_months_keep_separate_rows(tmp_path, fake_fetch):
    observations.main(["2025-05:2025-06", "--out", str(tmp_path)])

    rows = manifest.read(tmp_path / "manifest.csv")
    assert [r.partition for r in rows] == ["2025-05", "2025-06"]
