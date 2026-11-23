import csv
from pathlib import Path

import pytest

from scripts.bronze import preserve_bronze
from scripts.validate_dataset import file_hash, validate_dataset, window_contract


def rewrite(path, mutate):
    with path.open(newline="", encoding="utf-8") as stream:
        rows = list(csv.reader(stream))
    mutate(rows)
    with path.open("w", newline="", encoding="utf-8") as stream:
        csv.writer(stream).writerows(rows)


def test_validation_and_calendar_denominator(sample_source):
    result = validate_dataset(sample_source)
    assert result["valid"], result["errors"]
    assert result["profile_rows"] == 3
    assert result["activity_rows"] == result["unique_events"] == 3
    assert result["snapshot_date"] == "2026-11-11"
    assert result["lookback_start"] == "2026-10-13"
    assert result["daily_average_denominator"] == 2  # observed dates, not span=3
    assert float(result["unique_event_totals"]["usage_minutes"]) / 2 == 10
    assert result["observed_dates"] == ["2026-11-09", "2026-11-11"]


def test_thirty_day_window_is_inclusive():
    result = window_contract(["2026-10-12", "2026-10-13", "2026-11-11"])
    assert result["daily_average_denominator"] == 2
    assert result["observed_dates_in_window"] == ["2026-10-13", "2026-11-11"]


@pytest.mark.parametrize(
    "filename,row,column,value,message",
    [
        ("customer_profiles.csv", 1, 8, "2", "churned"),
        ("customer_profiles.csv", 2, 0, "1", "Duplicate customer_id"),
        ("customer_profiles.csv", 1, 1, "3.5", "integer"),
        ("customer_profiles.csv", 1, 2, "Unknown", "region"),
        ("activity_2026-11-09.csv", 1, 1, "999", "Unknown customer_id"),
        ("activity_2026-11-09.csv", 1, 2, "2026-11-10", "filename"),
        ("activity_2026-11-09.csv", 1, 3, "-1", "nonnegative"),
        ("activity_2026-11-09.csv", 1, 4, "NaN", "finite"),
        ("activity_2026-11-09.csv", 1, 4, "Infinity", "finite"),
        ("activity_2026-11-09.csv", 1, 5, "2", "integer"),
        ("activity_2026-11-09.csv", 1, 0, "", "Blank"),
    ],
)
def test_invalid_record_errors(sample_source, filename, row, column, value, message):
    rewrite(sample_source / filename, lambda rows: rows[row].__setitem__(column, value))
    report = validate_dataset(sample_source)
    assert not report["valid"]
    assert any(message in e and filename in e for e in report["errors"])


def test_schema_and_counts(sample_source):
    assert not validate_dataset(sample_source, expect_supplied=True)["valid"]
    rewrite(sample_source / "customer_profiles.csv", lambda rows: rows[0].pop())
    assert "header" in validate_dataset(sample_source)["errors"][0]


def test_exact_and_conflicting_duplicates(sample_source):
    path = sample_source / "activity_2026-11-09.csv"
    rewrite(path, lambda rows: rows.append(rows[1].copy()))
    report = validate_dataset(sample_source)
    assert report["valid"]
    assert report["identical_duplicate_events"] == 1
    assert report["activity_rows"] == 4 and report["unique_events"] == 3
    rewrite(path, lambda rows: rows[-1].__setitem__(3, "999"))
    report = validate_dataset(sample_source)
    assert not report["valid"]
    assert report["conflicting_duplicate_events"] == 1


def test_bronze_checksums_reuse_and_collision_preflight(sample_source, tmp_path):
    report = validate_dataset(sample_source)
    bronze = preserve_bronze(sample_source, tmp_path / "bronze", report)
    assert preserve_bronze(sample_source, tmp_path / "bronze", report) == bronze
    for name, info in report["files"].items():
        assert file_hash(bronze / name) == info["sha256"]
    (bronze / "customer_profiles.csv").write_text("do not overwrite")
    with pytest.raises(FileExistsError):
        preserve_bronze(sample_source, tmp_path / "bronze", report)
    assert (bronze / "customer_profiles.csv").read_text() == "do not overwrite"
    with pytest.raises(ValueError, match="overlap"):
        preserve_bronze(sample_source, sample_source / "nested", report)


def test_error_samples_are_bounded(sample_source):
    path = sample_source / "activity_2026-11-09.csv"
    rewrite(path, lambda rows: rows.extend([["bad"]] * 100))
    report = validate_dataset(sample_source)
    assert report["error_count"] == 100
    assert len(report["errors"]) == 30


def test_missing_source(tmp_path):
    report = validate_dataset(Path(tmp_path))
    assert not report["valid"]
    assert report["error_count"] >= 2


def test_invalid_input_never_starts_spark_or_writes_outputs(sample_source, tmp_path):
    from spark.batch_etl import run_batch

    rewrite(
        sample_source / "customer_profiles.csv",
        lambda rows: rows[1].__setitem__(8, "9"),
    )
    with pytest.raises(ValueError, match="churned"):
        run_batch(sample_source, tmp_path / "bronze", tmp_path / "silver")
    assert not (tmp_path / "bronze").exists()
    assert not (tmp_path / "silver").exists()
