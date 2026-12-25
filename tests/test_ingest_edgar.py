import zipfile
from pathlib import Path

import pandas as pd
import pytest

from src.ingest.edgar import land, merge_quoted_tabs, quarter_name

SUB = "adsh\tcik\tname\tsic\n0000001-24-000001\t320193\tAPPLE INC\t3571\n0000002-24-000002\t789019\tMICROSOFT CORP\t7372\n"
NUM = 'adsh\ttag\tversion\tddate\tqtrs\tuom\tvalue\n0000001-24-000001\tRevenues\tus-gaap/2023\t20231231\t1\tUSD\t119575000000\n0000001-24-000001\tNetIncomeLoss\tus-gaap/2023\t20231231\t1\tUSD\t33916000000\n0000002-24-000002\tRevenues\tus-gaap/2023\t20231231\t1\tUSD\t62020000000\n'
TAG = 'tag\tversion\tdatatype\ttlabel\nRevenues\tus-gaap/2023\tmonetary\tRevenues "net"\n'


@pytest.fixture
def archive(tmp_path: Path) -> Path:
    path = tmp_path / "2024q1.zip"
    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr("sub.txt", SUB)
        zf.writestr("num.txt", NUM)
        zf.writestr("tag.txt", TAG)
    return path


def read(raw: Path, table: str) -> pd.DataFrame:
    return pd.read_parquet(raw / table / "year=2024" / "quarter=1")


def test_quarter_name():
    assert quarter_name(2024, 1) == "2024q1"


@pytest.mark.parametrize("year,q", [(2024, 0), (2024, 5), (2008, 1)])
def test_quarter_name_rejects_invalid(year, q):
    with pytest.raises(ValueError):
        quarter_name(year, q)


def test_land_row_counts(archive, tmp_path):
    counts = land(archive, tmp_path / "raw", 2024, 1)
    assert counts == {"sub": 2, "num": 3, "tag": 1}


def test_land_keeps_everything_as_string(archive, tmp_path):
    raw = tmp_path / "raw"
    land(archive, raw, 2024, 1)
    num = read(raw, "num")
    assert num["value"].iloc[0] == "119575000000"  # no float rounding in raw
    assert read(raw, "sub")["cik"].iloc[0] == "320193"


def test_land_preserves_stray_quotes(archive, tmp_path):
    raw = tmp_path / "raw"
    land(archive, raw, 2024, 1)
    assert read(raw, "tag")["tlabel"].iloc[0] == 'Revenues "net"'


def test_land_adds_lineage_columns(archive, tmp_path):
    raw = tmp_path / "raw"
    land(archive, raw, 2024, 1)
    num = read(raw, "num")
    assert set(num["_source_file"]) == {"2024q1.zip/num.txt"}
    assert num["_ingested_at"].notna().all()


def test_land_is_idempotent(archive, tmp_path):
    raw = tmp_path / "raw"
    land(archive, raw, 2024, 1)
    land(archive, raw, 2024, 1)
    assert len(read(raw, "num")) == 3
    assert len(list((raw / "num" / "year=2024" / "quarter=1").glob("*.parquet"))) == 1


def test_land_fails_loudly_on_missing_table(tmp_path):
    bad = tmp_path / "2024q1.zip"
    with zipfile.ZipFile(bad, "w") as zf:
        zf.writestr("sub.txt", SUB)
    with pytest.raises(FileNotFoundError):
        land(bad, tmp_path / "raw", 2024, 1)


# --- lines with a tab inside a field (seen in the real 2025q4 num.txt) -------

NUM_HEADER = "adsh\ttag\tversion\tddate\tqtrs\tuom\tsegments\tcoreg\tvalue\tfootnote\n"
GOOD = "a-1\tRevenues\tus-gaap/2025\t20250930\t1\tUSD\t\t\t100\t\n"
QUOTED_TAB = 'a-1\tFairValue\tus-gaap/2025\t20250930\t0\tUSD\t"InvestmentIdentifier=Acme,\tTerm Loan;"\t\t250\t\n'
UNQUOTED_TAB = "a-1\tFairValue\tus-gaap/2025\t20250930\t0\tUSD\tInvestmentIdentifier=Beta,\tLoan;\t\t300\t\n"


def land_num(tmp_path: Path, body: str) -> dict:
    path = tmp_path / "2024q1.zip"
    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr("sub.txt", SUB)
        zf.writestr("num.txt", NUM_HEADER + body)
        zf.writestr("tag.txt", TAG)
    return land(path, tmp_path / "raw", 2024, 1)


def test_land_repairs_tab_inside_quoted_field(tmp_path):
    # The broken line comes first: pandas would otherwise read it as an index column.
    assert land_num(tmp_path, QUOTED_TAB + GOOD)["num"] == 2
    num = read(tmp_path / "raw", "num").set_index("tag")
    assert num.loc["FairValue", "segments"] == '"InvestmentIdentifier=Acme,\tTerm Loan;"'
    assert num.loc["FairValue", "value"] == "250"  # not shifted by one column
    assert num.loc["Revenues", "value"] == "100"
    assert num["_source_file"].notna().all()


def test_land_rejects_unquoted_tab_and_keeps_the_line(tmp_path):
    assert land_num(tmp_path, GOOD + UNQUOTED_TAB + QUOTED_TAB)["num"] == 2
    bad = read(tmp_path / "malformed", "num")
    assert list(zip(bad["line_no"], bad["n_fields"], bad["action"])) == [(3, 11, "rejected"), (4, 11, "repaired")]
    assert bad["raw_line"].iloc[0] == UNQUOTED_TAB.rstrip("\n")


def test_reland_clears_old_malformed_lines(tmp_path):
    land_num(tmp_path, GOOD + UNQUOTED_TAB)
    land_num(tmp_path, GOOD)
    assert len(read(tmp_path / "malformed", "num")) == 0


def test_land_handles_crlf_and_large_input(tmp_path):
    body = (GOOD * 40_000 + QUOTED_TAB).replace("\n", "\r\n")  # larger than one read buffer
    assert land_num(tmp_path, body)["num"] == 40_001
    assert set(read(tmp_path / "raw", "num")["footnote"]) == {""}


@pytest.mark.parametrize("line,expected", [
    ('x\t"a\tb"\ty', ["x", '"a\tb"', "y"]),
    ('x\t"a\tb\tc"\ty', ["x", '"a\tb\tc"', "y"]),
    ('x\t"say ""hi""\tb"\ty', ["x", '"say ""hi""\tb"', "y"]),
    ("x\ta\tb\ty", None),        # no quotes: ambiguous
    ('x\t"a\tb\ty', None),       # quote never closed
    ('x\ta "b\tc" d\ty', None),  # quote in the middle of a field is just text
])
def test_merge_quoted_tabs(line, expected):
    assert merge_quoted_tabs(line.split("\t"), 3) == expected
