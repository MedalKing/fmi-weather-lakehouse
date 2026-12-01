"""Station list from the fmi::ef::stations stored query (network 121, automatic weather stations).

Saves the raw XML and a flattened CSV, and records both in the manifest:

    python -m fmi_lakehouse.ingest.stations --out data/raw
"""

from __future__ import annotations

import argparse
import csv
import xml.etree.ElementTree as ET
from dataclasses import asdict, dataclass, fields
from datetime import UTC, datetime
from pathlib import Path

from fmi_lakehouse.ingest import manifest, wfs

STORED_QUERY = "fmi::ef::stations"
NETWORK_ID = 121
DATASET = "stations"

NS = {
    "wfs": "http://www.opengis.net/wfs/2.0",
    "gml": "http://www.opengis.net/gml/3.2",
    "ef": "http://inspire.ec.europa.eu/schemas/ef/4.0",
}
CODESPACE = "http://xml.fmi.fi/namespace/"


@dataclass(frozen=True)
class Station:
    fmisid: int
    name: str
    latitude: float
    longitude: float
    region: str | None
    wmo: str | None
    active_from: str | None  # ISO 8601, UTC
    active_to: str | None  # None while the station is still active


STATION_FIELDS = [f.name for f in fields(Station)]


def _name(facility: ET.Element, codespace: str) -> str | None:
    for el in facility.findall("gml:name", NS):
        if el.get("codeSpace") == CODESPACE + codespace:
            return (el.text or "").strip() or None
    return None


def parse_stations(xml: bytes) -> list[Station]:
    """Parse a fmi::ef::stations response into one Station per facility, sorted by fmisid.

    The response has no elevation; the coordinates are ETRS89 (EPSG:4258) lat/lon.
    """
    root = ET.fromstring(xml)
    stations = []
    for facility in root.iterfind("wfs:member/ef:EnvironmentalMonitoringFacility", NS):
        lat, lon = facility.findtext("ef:representativePoint/gml:Point/gml:pos", "", NS).split()
        period = facility.find(
            "ef:operationalActivityPeriod/ef:OperationalActivityPeriod/ef:activityTime/"
            "gml:TimePeriod",
            NS,
        )
        begin = end = None
        if period is not None:
            begin = period.findtext("gml:beginPosition", None, NS)
            end = period.findtext("gml:endPosition", None, NS) or None
        stations.append(
            Station(
                fmisid=int(facility.findtext("gml:identifier", "", NS)),
                name=_name(facility, "locationcode/name") or facility.findtext("ef:name", "", NS),
                latitude=float(lat),
                longitude=float(lon),
                region=_name(facility, "location/region"),
                wmo=_name(facility, "locationcode/wmo"),
                active_from=begin,
                active_to=end,
            )
        )
    return sorted(stations, key=lambda s: s.fmisid)


def write_csv(stations: list[Station], path: Path) -> None:
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=STATION_FIELDS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(asdict(s) for s in stations)


def download(out_dir: Path) -> list[Station]:
    """Download the station list into out_dir/stations/ and update out_dir/manifest.csv."""
    url = wfs.build_url(STORED_QUERY, networkid=NETWORK_ID)
    xml = wfs.fetch(url)
    stations = parse_stations(xml)
    fetched_at = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")

    target = out_dir / DATASET
    target.mkdir(parents=True, exist_ok=True)
    partition = f"network-{NETWORK_ID}"
    xml_path = target / f"{partition}.xml"
    csv_path = target / f"{partition}.csv"
    xml_path.write_bytes(xml)
    write_csv(stations, csv_path)

    manifest_path = out_dir / manifest.MANIFEST_NAME
    for path, kind in ((xml_path, "raw"), (csv_path, "flat")):
        manifest.upsert(
            manifest_path,
            manifest.ManifestRow(
                dataset=f"{DATASET}_{kind}",
                partition=partition,
                url=url,
                path=path.relative_to(out_dir).as_posix(),
                rows=len(stations),
                sha256=manifest.sha256_of(path),
                fetched_at=fetched_at,
            ),
        )
    return stations


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", type=Path, default=Path("data/raw"), help="raw data directory")
    args = parser.parse_args(argv)
    stations = download(args.out)
    print(f"{len(stations)} stations -> {args.out / DATASET}")


if __name__ == "__main__":
    main()
