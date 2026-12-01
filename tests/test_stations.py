import csv
from pathlib import Path

import pytest

from fmi_lakehouse.ingest import manifest, stations, wfs
from fmi_lakehouse.ingest.stations import Station

FIXTURE = Path(__file__).parent / "fixtures" / "stations_network121_sample.xml"


@pytest.fixture
def xml() -> bytes:
    return FIXTURE.read_bytes()


def test_parse_stations(xml):
    assert stations.parse_stations(xml) == [
        Station(
            100908, "Parainen Utö", 59.779094, 21.374788, "Parainen", "02981",
            "1881-02-01T00:00:00Z", None,
        ),
        Station(
            100971, "Helsinki Kaisaniemi", 60.17523, 24.94459, "Helsinki", "02978",
            "1844-07-01T00:00:00Z", None,
        ),
        # No WMO code for this station.
        Station(
            102008, "Inari Raja-Jooseppi Kontiojärvi", 68.470547, 28.315722, "Inari", None,
            "1960-03-01T00:00:00Z", None,
        ),
    ]  # fmt: skip


def test_parse_closed_station(xml):
    closed = xml.replace(
        b'<gml:endPosition indeterminatePosition="now"/>',
        b"<gml:endPosition>2020-12-31T00:00:00Z</gml:endPosition>",
        1,
    )
    assert stations.parse_stations(closed)[0].active_to == "2020-12-31T00:00:00Z"


def test_build_url():
    assert wfs.build_url("fmi::ef::stations", networkid=121) == (
        "https://opendata.fmi.fi/wfs?service=WFS&version=2.0.0&request=getFeature"
        "&storedquery_id=fmi::ef::stations&networkid=121"
    )


def test_download_writes_files_and_manifest(xml, tmp_path, monkeypatch):
    monkeypatch.setattr(wfs, "fetch", lambda url: xml)

    for _ in range(2):  # re-running replaces, never duplicates
        result = stations.download(tmp_path)

    assert len(result) == 3
    assert (tmp_path / "stations" / "network-121.xml").read_bytes() == xml
    with (tmp_path / "stations" / "network-121.csv").open(encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    assert [r["fmisid"] for r in rows] == ["100908", "100971", "102008"]
    assert rows[2]["wmo"] == ""

    entries = manifest.read(tmp_path / "manifest.csv")
    assert [(e.dataset, e.partition, e.rows) for e in entries] == [
        ("stations_flat", "network-121", 3),
        ("stations_raw", "network-121", 3),
    ]
    raw = manifest.find(tmp_path / "manifest.csv", "stations_raw", "network-121")
    assert raw.path == "stations/network-121.xml"
    assert raw.sha256 == manifest.sha256_of(tmp_path / raw.path)


def test_parse_multiple_periods_and_blank_dates(xml):
    two_periods = xml.replace(
        b"</ef:operationalActivityPeriod>",
        b"</ef:operationalActivityPeriod><ef:operationalActivityPeriod>"
        b"<ef:OperationalActivityPeriod><ef:activityTime><gml:TimePeriod>"
        b'<gml:beginPosition indeterminatePosition="unknown"/>'
        b"<gml:endPosition>  1990-01-01T00:00:00Z  </gml:endPosition>"
        b"</gml:TimePeriod></ef:activityTime></ef:OperationalActivityPeriod>"
        b"</ef:operationalActivityPeriod>",
        1,
    )
    # An old closed period plus the current open one: still active, earliest known begin.
    first = stations.parse_stations(two_periods)[0]
    assert (first.active_from, first.active_to) == ("1881-02-01T00:00:00Z", None)

    closed = xml.replace(
        b'<gml:endPosition indeterminatePosition="now"/>',
        b"<gml:endPosition> 2020-12-31T00:00:00Z </gml:endPosition>",
        1,
    )
    assert stations.parse_stations(closed)[0].active_to == "2020-12-31T00:00:00Z"


EXCEPTION_REPORT = b"""<?xml version="1.0" encoding="UTF-8"?>
<ExceptionReport xmlns="http://www.opengis.net/ows/1.1" version="2.0.0">
  <Exception exceptionCode="OperationProcessingFailed">
    <ExceptionText>Too many requests</ExceptionText>
  </Exception>
</ExceptionReport>"""


@pytest.mark.parametrize(
    ("mutate", "message"),
    [
        (lambda x: EXCEPTION_REPORT, "Too many requests"),
        (lambda x: b"<html>Bad gateway</html>", "expected wfs:FeatureCollection"),
        (lambda x: x.replace(b'numberMatched="3"', b'numberMatched="182"'), "3 of 182"),
        (lambda x: x[: len(x) // 2], "not XML"),
    ],
)
def test_parse_rejects_bad_responses(xml, mutate, message):
    with pytest.raises(wfs.WfsResponseError, match=message):
        stations.parse_stations(mutate(xml))


def test_failed_download_keeps_existing_files(xml, tmp_path, monkeypatch):
    monkeypatch.setattr(wfs, "fetch", lambda url: xml)
    stations.download(tmp_path)
    before = {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()}

    empty = xml.split(b"<wfs:member>")[0].replace(b'"3"', b'"0"') + b"</wfs:FeatureCollection>"
    for bad in (EXCEPTION_REPORT, empty):
        monkeypatch.setattr(wfs, "fetch", lambda url, bad=bad: bad)
        with pytest.raises(wfs.WfsResponseError):
            stations.download(tmp_path)

    assert {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()} == before
