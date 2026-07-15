from pathlib import Path

import pandas as pd
import pytest


RAW_ROWS = 15_011
CLEAN_ROWS = 15_003
VALID_CATEGORIES = {
    "open_qa",
    "general_qa",
    "classification",
    "closed_qa",
    "brainstorming",
    "information_extraction",
    "summarization",
    "creative_writing",
}
UTF8_BOM = b"\xef\xbb\xbf"


def test_raw_jsonl_has_expected_row_count(project_root: Path) -> None:
    raw_files = sorted((project_root / "data" / "raw").rglob("*.jsonl"))
    assert raw_files, "No JSONL source file found under data/raw"

    non_empty_rows = 0
    for raw_file in raw_files:
        with raw_file.open("r", encoding="utf-8") as source:
            non_empty_rows += sum(bool(line.strip()) for line in source)

    assert non_empty_rows == RAW_ROWS


def test_ods_has_expected_row_count(ods_df: pd.DataFrame) -> None:
    assert len(ods_df) == RAW_ROWS


def test_dwd_clean_contract(clean_df: pd.DataFrame) -> None:
    assert len(clean_df) == CLEAN_ROWS

    record_ids = clean_df["record_id"].astype("string")
    assert record_ids.is_unique
    assert record_ids.str.fullmatch(r"[0-9a-f]{64}", na=False).all()

    for column in ("record_id", "instruction", "response", "category"):
        values = clean_df[column].astype("string")
        assert values.notna().all(), f"{column} contains null values"
        assert values.str.strip().ne("").all(), f"{column} contains blank values"

    actual_categories = set(clean_df["category"].unique())
    assert actual_categories == VALID_CATEGORIES


def test_scored_contract(scored_df: pd.DataFrame) -> None:
    assert len(scored_df) == CLEAN_ROWS
    assert scored_df["record_id"].is_unique
    assert scored_df["quality_score"].between(0, 100, inclusive="both").all()

    score = scored_df["quality_score"]
    expected_grade = pd.Series("D", index=scored_df.index)
    expected_grade.loc[score >= 60] = "C"
    expected_grade.loc[score >= 75] = "B"
    expected_grade.loc[score >= 90] = "A"

    pd.testing.assert_series_equal(
        scored_df["quality_grade"].astype("string"),
        expected_grade.astype("string"),
        check_names=False,
    )


def test_dws_category_summary_contract(category_summary_df: pd.DataFrame) -> None:
    assert len(category_summary_df) == 8
    assert category_summary_df["category"].is_unique
    assert set(category_summary_df["category"]) == VALID_CATEGORIES
    assert int(category_summary_df["row_count"].sum()) == CLEAN_ROWS


def test_dws_grade_summary_contract(grade_summary_df: pd.DataFrame) -> None:
    assert grade_summary_df["quality_grade"].is_unique
    assert set(grade_summary_df["quality_grade"]).issubset({"A", "B", "C", "D"})
    assert int(grade_summary_df["row_count"].sum()) == CLEAN_ROWS


@pytest.mark.parametrize(
    ("filename", "expected_rows", "dws_fixture_name"),
    [
        ("category_quality_report.csv", 8, "category_summary_df"),
        ("quality_grade_report.csv", 3, "grade_summary_df"),
        ("quality_flag_report.csv", 12, "flag_summary_df"),
    ],
)
def test_dws_csv_reports_are_bom_encoded_and_match_parquet(
    request: pytest.FixtureRequest,
    project_root: Path,
    filename: str,
    expected_rows: int,
    dws_fixture_name: str,
) -> None:
    csv_path = project_root / "reports" / filename
    assert csv_path.is_file()
    assert csv_path.read_bytes().startswith(UTF8_BOM)

    csv_df = pd.read_csv(csv_path, encoding="utf-8-sig")
    dws_df = request.getfixturevalue(dws_fixture_name)
    assert len(csv_df) == expected_rows
    assert len(csv_df) == len(dws_df)
    assert list(csv_df.columns) == list(dws_df.columns)


def test_low_quality_csv_is_bom_encoded_and_complete(
    project_root: Path, scored_df: pd.DataFrame
) -> None:
    csv_path = project_root / "reports" / "low_quality_samples.csv"
    assert csv_path.is_file()
    assert csv_path.read_bytes().startswith(UTF8_BOM)

    low_quality_df = pd.read_csv(csv_path, encoding="utf-8-sig")
    expected_ids = set(
        scored_df.loc[scored_df["quality_grade"] != "A", "record_id"].astype(str)
    )

    assert len(low_quality_df) == 124
    assert len(low_quality_df) == len(expected_ids)
    assert low_quality_df["record_id"].is_unique
    assert set(low_quality_df["record_id"].astype(str)) == expected_ids
