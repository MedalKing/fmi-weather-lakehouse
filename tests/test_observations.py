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


@pytest.mark.parametrize(
    "bad", ["2025-13", "2025-6", "2025", "2025-02:2025-01", "2025-06:", ":2025-06", "2025-06\n"]
)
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
    assert summary.last == datetime(2025, 6, 1, 2, tzinfo=UTC)


def test_a_month_cut_short_is_refused_when_asked(tmp_path, xml, monkeypatch):
    # The sample ends at 02:00 on the 1st, so as a whole month it stops early.
    monkeypatch.setattr(wfs, "fetch", lambda url: xml)
    with pytest.raises(wfs.WfsResponseError, match="before the month does"):
        observations.ingest_month(tmp_path, Month(2025, 6), through_last_hour=True)
    assert list(tmp_path.rglob("*.gz*")) == []
    assert manifest.read(tmp_path / "manifest.csv") == []

    june_30_23 = str(int(datetime(2025, 6, 30, 23, tzinfo=UTC).timestamp())).encode()
    full = xml.replace(b"1748743200", june_30_23)
    monkeypatch.setattr(wfs, "fetch", lambda url: full)
    assert observations.ingest_month(tmp_path, Month(2025, 6), through_last_hour=True)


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


STATIONS_FIXTURE = Path(__file__).parent / "fixtures" / "stations_network121_sample.xml"
EXCEPTION_REPORT = b"""<?xml version="1.0" encoding="UTF-8"?>
<ExceptionReport xmlns="http://www.opengis.net/ows/1.1" version="2.0.0">
  <Exception exceptionCode="InvalidParameterValue">
    <ExceptionText>Too long time interval</ExceptionText>
  </Exception>
</ExceptionReport>"""


def _empty(xml: bytes) -> bytes:
    head = xml.split(b"<wfs:member>")[0]
    return head.replace(b'"1"', b'"0"') + b"</wfs:FeatureCollection>"


@pytest.mark.parametrize(
    ("make", "message"),
    [
        (lambda xml: EXCEPTION_REPORT, "Too long time interval"),
        (lambda xml: STATIONS_FIXTURE.read_bytes(), "no gmlcov:MultiPointCoverage"),
        (lambda xml: xml.replace(b'numberMatched="1"', b'numberMatched="2"'), "1 of 2"),
        (lambda xml: xml.replace(b'name="WAWA_PT1H_RANK"', b'name="OTHER"'), "unexpected"),
        (_empty, "no observations"),
    ],
)
def test_bad_responses_leave_nothing_behind(tmp_path, xml, monkeypatch, make, message):
    monkeypatch.setattr(wfs, "fetch", lambda url: make(xml))
    with pytest.raises(wfs.WfsResponseError, match=message):
        observations.ingest_month(tmp_path, Month(2025, 6))
    assert list(tmp_path.rglob("*.gz*")) == []
    assert manifest.read(tmp_path / "manifest.csv") == []


def test_gzip_has_no_file_name(tmp_path, fake_fetch):
    observations.ingest_month(tmp_path, Month(2025, 6))
    header = (tmp_path / "observations_hourly" / "2025-06.xml.gz").read_bytes()[:10]
    assert header[3] & 0x08 == 0  # FNAME flag unset
    assert sorted(p.name for p in (tmp_path / "observations_hourly").iterdir()) == [
        "2025-06.xml.gz"
    ]


def test_ingest_month_redownloads_a_missing_file(tmp_path, fake_fetch):
    observations.ingest_month(tmp_path, Month(2025, 6))
    (tmp_path / "observations_hourly" / "2025-06.xml.gz").unlink()

    assert observations.ingest_month(tmp_path, Month(2025, 6)) is not None
    assert len(fake_fetch) == 2


def test_unfinished_months_are_refused(tmp_path, fake_fetch):
    now = datetime.now(UTC)
    with pytest.raises(ValueError, match="not finished"):
        observations.ingest_month(tmp_path, Month(now.year, now.month))
    assert fake_fetch == []
