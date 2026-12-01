import re
from datetime import UTC, datetime
from pathlib import Path

import pytest

from fmi_lakehouse import coverage
from fmi_lakehouse.ingest import observations

FIXTURE = Path(__file__).parent / "fixtures" / "observations_hourly_sample.xml"


def test_parse_fixture() -> None:
    rows = list(coverage.parse(FIXTURE.read_bytes()))
    assert len(rows) == 2 * 3 * len(observations.PARAMETERS)
    assert rows[0] == coverage.Observation(
        100971, datetime(2025, 6, 1, 0, tzinfo=UTC), "TA_PT1H_AVG", 9.7
    )
    assert {r.fmisid for r in rows} == {100971, 100996}
    assert {r.ts_utc.hour for r in rows} == {0, 1, 2}
    # Harmaja has no precipitation sensor: NaN in the response becomes None.
    harmaja_pra = [r.value for r in rows if r.fmisid == 100996 and r.parameter == "PRA_PT1H_ACC"]
    assert harmaja_pra == [None, None, None]
    last = rows[-1]
    assert (last.fmisid, last.ts_utc.hour, last.parameter, last.value) == (
        100996,
        2,
        "WAWA_PT1H_RANK",
        0.0,
    )


def test_unknown_coordinates_fail() -> None:
    xml = FIXTURE.read_bytes().replace(b"60.10512 24.97539  1748736000", b"61.0 25.0 1748736000")
    with pytest.raises(ValueError, match="no station at 61.0 25.0"):
        list(coverage.parse(xml))


def test_shared_coordinates_fail() -> None:
    harmaja, kaisaniemi = b"<gml:pos>60.10512 24.97539 ", b"<gml:pos>60.17523 24.94459 "
    xml = FIXTURE.read_bytes().replace(harmaja, kaisaniemi)
    with pytest.raises(ValueError, match="two stations share"):
        list(coverage.parse(xml))


def test_ragged_values_fail() -> None:
    xml = FIXTURE.read_bytes().replace(b"1011.9 0.0 \n", b"1011.9 \n", 1)
    with pytest.raises(ValueError, match="values for 6 rows x 12 fields"):
        list(coverage.parse(xml))


def test_missing_fields_fail() -> None:
    xml = re.sub(rb"<swe:field [^>]*/>", b"", FIXTURE.read_bytes())
    xml = re.sub(rb"(<gml:doubleOrNilReasonTupleList>).*?(</gml)", rb"\1\2", xml, flags=re.S)
    with pytest.raises(ValueError, match="missing or unnamed swe:field"):
        list(coverage.parse(xml))


def test_bad_position_fails() -> None:
    xml = FIXTURE.read_bytes().replace(b"<gml:pos>60.10512 24.97539 ", b"<gml:pos>60.10512 ")
    with pytest.raises(ValueError, match="'point-100996' has position"):
        list(coverage.parse(xml))
