import zipfile

import pytest

from producers.readers import discover_units, iter_rows
from tests.helpers import PUMS_PERSON_HEADER, pums_rows, write_csv, write_zip


def test_zip_members_are_filtered_and_sorted(pums_zip):
    units = discover_units([str(pums_zip)], "zip_csv", "utf-8-sig", "psam_p*.csv")
    assert [u.member for u in units] == ["psam_pusa.csv", "psam_pusb.csv"]  # le PDF est ignoré
    assert units[0].unit_id.endswith("csv_pus.zip!psam_pusa.csv")


def test_rows_are_streamed_as_dicts(pums_zip):
    unit = discover_units([str(pums_zip)], "zip_csv", "utf-8-sig", "psam_p*.csv")[0]
    rows = [row for _h, row in iter_rows(unit)]
    assert len(rows) == 30
    assert rows[0].line == 1
    assert rows[0].record["SERIALNO"] == "2023HU0000001"
    assert rows[0].record["STATE"] == "50"


def test_resume_skips_already_sent_lines(pums_zip):
    unit = discover_units([str(pums_zip)], "zip_csv", "utf-8-sig", "psam_p*.csv")[0]
    rows = [row for _h, row in iter_rows(unit, start_after=25)]
    assert [r.line for r in rows] == [26, 27, 28, 29, 30]


def test_latin1_csv_is_decoded(tmp_path):
    path = write_csv(tmp_path / "popest.csv", ["STATE", "COUNTY", "CTYNAME"], [["35", "013", "Doña Ana County"]], "latin-1")
    unit = discover_units([str(path)], "csv", "latin-1")[0]
    (_h, row), = list(iter_rows(unit))
    assert row.record["CTYNAME"] == "Doña Ana County"


def test_utf8_bom_is_stripped_from_header(tmp_path):
    path = tmp_path / "bom.csv"
    path.write_bytes("﻿SERIALNO,STATE\r\nA1,06\r\n".encode("utf-8"))
    unit = discover_units([str(path)], "csv", "utf-8-sig")[0]
    (_h, row), = list(iter_rows(unit))
    assert row.record == {"SERIALNO": "A1", "STATE": "06"}


def test_malformed_line_is_reported_not_raised(tmp_path):
    path = tmp_path / "bad.csv"
    path.write_text("A,B,C\n1,2,3\n4,5\n6,7,8\n\n", encoding="utf-8")
    unit = discover_units([str(path)], "csv")[0]
    rows = [row for _h, row in iter_rows(unit)]
    assert [r.line for r in rows] == [1, 2, 3]          # la ligne vide finale est ignorée
    assert rows[1].record is None and "2 colonnes" in rows[1].error
    assert rows[2].record == {"A": "6", "B": "7", "C": "8"}


def test_truncated_zip_gives_clear_error(tmp_path, pums_zip):
    broken = tmp_path / "broken.zip"
    broken.write_bytes(pums_zip.read_bytes()[:200])
    with pytest.raises(ValueError, match="archive ZIP invalide"):
        discover_units([str(broken)], "zip_csv", member_pattern="*.csv")


def test_glob_patterns_and_unknown_format(tmp_path):
    write_zip(tmp_path / "pums/2023/5-Year/csv_pvt.zip", {"psam_p50.csv": (PUMS_PERSON_HEADER, pums_rows(2))})
    write_zip(tmp_path / "pums/2023/5-Year/csv_hvt.zip", {"psam_h50.csv": (["SERIALNO"], [["x"]])})
    units = discover_units([str(tmp_path / "pums/*/*/csv_p*.zip")], "zip_csv", member_pattern="psam_p*.csv")
    assert len(units) == 1 and zipfile.is_zipfile(units[0].path)
    with pytest.raises(ValueError):
        discover_units([], "parquet")
