"""Hourly observations for all of Finland, one WFS request per calendar month (UTC).

Each month is saved as gzipped raw multipointcoverage XML and recorded in the manifest.
Months already in the manifest with a matching file are skipped unless --force is given:

    python -m fmi_lakehouse.ingest.observations 2025-06
    python -m fmi_lakehouse.ingest.observations 2016-01:2025-12
"""

from __future__ import annotations

import argparse
import gzip
import re
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from fmi_lakehouse.ingest import manifest, wfs

STORED_QUERY = "fmi::observations::weather::hourly::multipointcoverage"
DATASET = "observations_hourly"

# lon_min, lat_min, lon_max, lat_max (WGS84); covers mainland Finland and Åland.
FINLAND_BBOX = "19.0,59.5,31.6,70.1"

# The 12 hourly parameters the stored query returns by default, pinned so the schema
# can't change under us.
PARAMETERS = (
    "TA_PT1H_AVG",  # air temperature, mean (°C)
    "TA_PT1H_MAX",
    "TA_PT1H_MIN",
    "RH_PT1H_AVG",  # relative humidity (%)
    "WS_PT1H_AVG",  # wind speed (m/s)
    "WS_PT1H_MAX",
    "WS_PT1H_MIN",
    "WD_PT1H_AVG",  # wind direction (deg)
    "PRA_PT1H_ACC",  # precipitation amount (mm)
    "PRI_PT1H_MAX",  # precipitation intensity, max (mm/h)
    "PA_PT1H_AVG",  # air pressure (hPa)
    "WAWA_PT1H_RANK",  # present weather code
)

# The stored query rejects spans over 744 h; a month ending at hh:23 is at most 743 h.
MAX_SPAN = timedelta(hours=744)

NS = {
    "wfs": "http://www.opengis.net/wfs/2.0",
    "gml": "http://www.opengis.net/gml/3.2",
    "gmlcov": "http://www.opengis.net/gmlcov/1.0",
    "swe": "http://www.opengis.net/swe/2.0",
}
MONTH_RE = re.compile(r"\A(\d{4})-(\d{2})\Z", re.ASCII)


@dataclass(frozen=True, order=True)
class Month:
    year: int
    month: int

    @classmethod
    def parse(cls, text: str) -> Month:
        match = MONTH_RE.match(text)
        if not match or not 1 <= int(match.group(2)) <= 12:
            raise ValueError(f"not a YYYY-MM month: {text!r}")
        return cls(int(match.group(1)), int(match.group(2)))

    def __str__(self) -> str:
        return f"{self.year:04d}-{self.month:02d}"

    def next(self) -> Month:
        return Month(self.year + self.month // 12, self.month % 12 + 1)

    def window(self) -> tuple[datetime, datetime]:
        """First and last hour of the month in UTC, both inclusive."""
        start = datetime(self.year, self.month, 1, tzinfo=UTC)
        nxt = self.next()
        end = datetime(nxt.year, nxt.month, 1, tzinfo=UTC) - timedelta(hours=1)
        return start, end


def month_range(spec: str) -> list[Month]:
    """'2025-06' -> [2025-06]; '2025-11:2026-02' -> four months, both ends inclusive."""
    first, sep, last = spec.partition(":")
    start = Month.parse(first)
    end = Month.parse(last) if sep else start
    if end < start:
        raise ValueError(f"empty month range: {spec!r}")
    months = [start]
    while months[-1] < end:
        months.append(months[-1].next())
    return months


def _iso(ts: datetime) -> str:
    return ts.strftime("%Y-%m-%dT%H:%M:%SZ")


def build_url(month: Month) -> str:
    start, end = month.window()
    assert end - start < MAX_SPAN
    return wfs.build_url(
        STORED_QUERY,
        bbox=FINLAND_BBOX,
        starttime=_iso(start),
        endtime=_iso(end),
        parameters=",".join(PARAMETERS),
    )


@dataclass(frozen=True)
class CoverageSummary:
    rows: int  # station-hours
    fields: tuple[str, ...]
    last: datetime | None = None  # the latest hour in the response


def summarize(xml: bytes) -> CoverageSummary:
    """Count station-hour rows in a multipointcoverage response and check its shape.

    Raises wfs.WfsResponseError for an error, non-coverage or truncated response.
    """
    root = wfs.parse_feature_collection(xml)
    rows = 0
    fields: tuple[str, ...] = ()
    last = None
    for member in root.iterfind("wfs:member", NS):
        coverage = member.find(".//gmlcov:MultiPointCoverage", NS)
        if coverage is None:
            raise wfs.WfsResponseError("a wfs:member has no gmlcov:MultiPointCoverage")
        positions = coverage.findtext(".//gmlcov:positions", "", NS).split()
        values = coverage.findtext(".//gml:doubleOrNilReasonTupleList", "", NS).split()
        names = tuple(f.get("name", "") for f in coverage.iterfind(".//swe:field", NS))
        if len(positions) % 3:
            raise ValueError("positions are not lat/lon/time triples")
        n = len(positions) // 3
        if len(values) != n * len(names):
            raise ValueError(f"{len(values)} values for {n} rows x {len(names)} fields")
        if fields and names != fields:
            raise ValueError(f"inconsistent fields: {names} vs {fields}")
        rows, fields = rows + n, names
        if n:
            latest = max(int(t) for t in positions[2::3])
            last = latest if last is None else max(last, latest)
    return CoverageSummary(
        rows, fields, None if last is None else datetime.fromtimestamp(last, UTC)
    )


def month_path(out_dir: Path, month: Month) -> Path:
    return out_dir / DATASET / f"{month}.xml.gz"


def is_complete(out_dir: Path, month: Month) -> bool:
    row = manifest.find(out_dir / manifest.MANIFEST_NAME, DATASET, str(month))
    path = month_path(out_dir, month)
    return row is not None and path.exists() and manifest.sha256_of(path) == row.sha256


def ingest_month(
    out_dir: Path, month: Month, *, force: bool = False, through_last_hour: bool = False
) -> manifest.ManifestRow | None:
    """Download one month. Returns its manifest row, or None if skipped as complete.

    through_last_hour: also require data for the month's last hour. The monthly job sets
    it, since a month that has only just ended is the one FMI might still be filling in;
    every month of 2016-2025 runs from its first hour to its last.
    """
    if month.window()[1] >= datetime.now(UTC):
        raise ValueError(f"{month} has not finished yet; only complete months are ingested")
    if not force and is_complete(out_dir, month):
        return None
    url = build_url(month)
    xml = wfs.fetch(url)
    summary = summarize(xml)
    # Every month since 2016 has data across Finland, so an empty one means a bad response;
    # failing here keeps it out of the manifest, where it would be skipped as complete.
    if summary.rows == 0:
        raise wfs.WfsResponseError(f"{month}: the response has no observations")
    if summary.fields != PARAMETERS:
        raise wfs.WfsResponseError(f"{month}: unexpected fields {summary.fields}")
    if through_last_hour and summary.last != month.window()[1]:
        raise wfs.WfsResponseError(
            f"{month}: the data ends at {summary.last}, before the month does"
        )

    path = month_path(out_dir, month)
    # gzip.compress writes no file name, and mtime=0 fixes the timestamp, so the bytes,
    # and the checksum, depend on the content only.
    manifest.write_atomic(path, gzip.compress(xml, mtime=0))

    row = manifest.ManifestRow(
        dataset=DATASET,
        partition=str(month),
        url=url,
        path=path.relative_to(out_dir).as_posix(),
        rows=summary.rows,
        sha256=manifest.sha256_of(path),
        fetched_at=_iso(datetime.now(UTC)),
    )
    manifest.upsert(out_dir / manifest.MANIFEST_NAME, row)
    return row


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("months", help="YYYY-MM, or an inclusive range YYYY-MM:YYYY-MM")
    parser.add_argument("--out", type=Path, default=Path("data/raw"), help="raw data directory")
    parser.add_argument("--force", action="store_true", help="re-download complete months")
    args = parser.parse_args(argv)
    for month in month_range(args.months):
        row = ingest_month(args.out, month, force=args.force)
        if row is None:
            print(f"{month}: complete, skipped")
        else:
            print(f"{month}: {row.rows} station-hours -> {row.path}", flush=True)


if __name__ == "__main__":
    main()
