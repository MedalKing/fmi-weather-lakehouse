"""Parse FMI multipointcoverage XML into long rows (standard library only).

A response has one or more ``wfs:member`` elements. Each one holds:
- ``gml:Point`` elements whose ids are ``point-<fmisid>`` and whose ``gml:pos`` is "lat lon";
- ``gmlcov:positions``: one "lat lon unixtime" triple per row;
- ``gml:doubleOrNilReasonTupleList``: one value per row and field, row-major;
- ``swe:field`` elements naming the fields in order.

Rows are matched to stations by their coordinates.
"""

from __future__ import annotations

import math
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import NamedTuple

from fmi_lakehouse.ingest import wfs

NS = {
    "wfs": "http://www.opengis.net/wfs/2.0",
    "gml": "http://www.opengis.net/gml/3.2",
    "gmlcov": "http://www.opengis.net/gmlcov/1.0",
    "swe": "http://www.opengis.net/swe/2.0",
}
_GML_ID = f"{{{NS['gml']}}}id"


class Observation(NamedTuple):
    fmisid: int
    ts_utc: datetime
    parameter: str
    value: float | None  # FMI's NaN (no value) becomes None


def _coords(lat: str, lon: str) -> tuple[float, float]:
    return float(lat), float(lon)


def parse(xml: bytes) -> Iterator[Observation]:
    """Yield one Observation per station, hour and field, in document order.

    Raises wfs.WfsResponseError for an error or truncated response, and ValueError for a
    coverage whose positions, values, fields or stations don't line up.
    """
    root = wfs.parse_feature_collection(xml)
    for member in root.iterfind("wfs:member", NS):
        stations: dict[tuple[float, float], int] = {}
        for point in member.iterfind(".//gml:Point", NS):
            point_id = point.get(_GML_ID, "")
            if not point_id.startswith("point-"):
                raise ValueError(f"unexpected gml:Point id {point_id!r}")
            pos = point.findtext("gml:pos", "", NS).split()
            if len(pos) != 2:
                raise ValueError(f"gml:Point {point_id!r} has position {pos!r}, not lat lon")
            key = _coords(*pos)
            if key in stations:
                raise ValueError(f"two stations share the coordinates {key}")
            stations[key] = int(point_id.removeprefix("point-"))

        coverage = member.find(".//gmlcov:MultiPointCoverage", NS)
        if coverage is None:
            raise wfs.WfsResponseError("a wfs:member has no gmlcov:MultiPointCoverage")
        fields = [f.get("name", "") for f in coverage.iterfind(".//swe:field", NS)]
        if not fields or not all(fields):
            raise ValueError(f"missing or unnamed swe:field elements: {fields}")
        positions = coverage.findtext(".//gmlcov:positions", "", NS).split()
        values = coverage.findtext(".//gml:doubleOrNilReasonTupleList", "", NS).split()
        if len(positions) % 3:
            raise ValueError("positions are not lat/lon/time triples")
        n = len(positions) // 3
        if len(values) != n * len(fields):
            raise ValueError(f"{len(values)} values for {n} rows x {len(fields)} fields")

        for i in range(n):
            lat, lon, unixtime = positions[3 * i : 3 * i + 3]
            fmisid = stations.get(_coords(lat, lon))
            if fmisid is None:
                raise ValueError(f"no station at {lat} {lon}")
            ts = datetime.fromtimestamp(int(unixtime), UTC)
            for j, field in enumerate(fields):
                value = float(values[i * len(fields) + j])
                yield Observation(fmisid, ts, field, None if math.isnan(value) else value)
