"""Write the Nuuksio fixtures for tests/test_nuuksio.py.

- ``nuuksio_hourly.csv.gz``: Espoo Nuuksio's (fmisid 852678) hourly silver rows for
  2016-2025, with only the columns gold daily uses.
- ``nuuksio_daily_clean.csv.gz``: the thesis's processed daily file, gzipped, as
  published in MedalKing/interpretability-regularization-weather
  (``data/processed/nuuksio_daily_clean.csv``).

    python scripts/make_nuuksio_fixture.py --silver data/delta/silver \\
        --thesis-csv path/to/nuuksio_daily_clean.csv
"""

from __future__ import annotations

import argparse
import csv
import gzip
import io
from pathlib import Path

from pyspark.sql import functions as F

from fmi_lakehouse.spark import get_spark
from fmi_lakehouse.transforms import silver as silver_mod

NUUKSIO = 852678
FIXTURES = Path(__file__).resolve().parent.parent / "tests" / "fixtures"
FIRST_YEAR, LAST_YEAR = 2016, 2025  # the thesis period
COLUMNS = ["air_temp_max_c", "air_temp_min_c", "air_temp_avg_c", "precip_mm"]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--silver", default="data/delta/silver")
    parser.add_argument("--thesis-csv", required=True, type=Path)
    args = parser.parse_args()

    spark = get_spark("nuuksio-fixture")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    rows = (
        silver_mod.read_table(spark, args.silver)
        .where((F.col("fmisid") == NUUKSIO) & F.col("year").between(FIRST_YEAR, LAST_YEAR))
        .select(
            # ISO 8601 with "Z"; date_format uses the session time zone, set to UTC above.
            F.date_format("ts_utc", "yyyy-MM-dd'T'HH:mm'Z'").alias("ts_utc"),
            *COLUMNS,
            F.array_join("qc_flags", ";").alias("qc_flags"),
        )
        .orderBy("ts_utc")
        .collect()
    )
    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\n")
    writer.writerow(["ts_utc", *COLUMNS, "qc_flags"])
    for r in rows:
        values = ["" if r[c] is None else repr(r[c]) for c in COLUMNS]
        writer.writerow([r.ts_utc, *values, r.qc_flags or ""])
    data = out.getvalue().encode()
    (FIXTURES / "nuuksio_hourly.csv.gz").write_bytes(gzip.compress(data, 9, mtime=0))
    thesis = args.thesis_csv.read_bytes()
    (FIXTURES / "nuuksio_daily_clean.csv.gz").write_bytes(gzip.compress(thesis, 9, mtime=0))
    days = len(thesis.splitlines()) - 1  # less the header
    print(f"{len(rows)} hourly rows, {days} thesis days")


if __name__ == "__main__":
    main()
