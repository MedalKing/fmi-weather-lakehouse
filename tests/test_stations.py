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
