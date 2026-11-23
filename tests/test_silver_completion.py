import json

import pytest

from scripts.silver_completion import read_completion, write_completion
from scripts.validate_dataset import file_hash


@pytest.fixture
def completion(tmp_path):
    attempt = tmp_path / ("attempt-" + "a" * 32)
    files = {}
    for table in ("customers", "daily_activity"):
        path = attempt / table / "part-00000.parquet"
        path.parent.mkdir(parents=True)
        path.write_bytes(b"verified output")
        files[path.relative_to(attempt).as_posix()] = file_hash(path)
    report = {"valid": True, "profile_rows": 3}
    result = {
        "attempt": attempt.name,
        "counts": {"customers": 3, "customer_days": 2, "events": 3},
        "validation": report,
        "parquet_files": files,
    }
    return tmp_path / "completed.json", report, result


def test_valid_completion_and_changed_output(completion):
    marker, report, result = completion
    write_completion(marker, result)
    assert read_completion(marker, report) == result
    output = marker.parent / result["attempt"] / next(iter(result["parquet_files"]))
    output.write_bytes(b"changed")
    with pytest.raises(ValueError, match="changed"):
        read_completion(marker, report)
    assert marker.exists()


@pytest.mark.parametrize("invalid", ['{"attempt":', "{}", "[]", "null"])
def test_partial_marker_preserved_and_recoverable(completion, invalid):
    marker, report, result = completion
    marker.write_text(invalid)
    assert read_completion(marker, report) is None
    archived = list(marker.parent.glob("completed-invalid-*.json"))
    assert len(archived) == 1 and archived[0].read_text() == invalid
    assert (marker.parent / result["attempt"]).exists()
    write_completion(marker, result)
    assert read_completion(marker, report) == result


def test_interrupted_replace_preserves_success(completion, monkeypatch):
    from scripts import silver_completion

    marker, report, result = completion
    write_completion(marker, result)
    original = marker.read_bytes()
    replace = silver_completion.os.replace

    def interrupt(*args):
        raise OSError("simulated interruption")

    monkeypatch.setattr(silver_completion.os, "replace", interrupt)
    with pytest.raises(OSError, match="interruption"):
        write_completion(marker, result)
    assert marker.read_bytes() == original
    assert read_completion(marker, report) == result
    assert len(list(marker.parent.glob("completed-pending-*.json"))) == 1
    monkeypatch.setattr(silver_completion.os, "replace", replace)
    write_completion(marker, result)
    assert read_completion(marker, report) == result


def test_interrupted_first_write_never_signals_completion(completion, monkeypatch):
    from scripts import silver_completion

    marker, report, result = completion
    replace = silver_completion.os.replace
    monkeypatch.setattr(
        silver_completion.os,
        "replace",
        lambda *args: (_ for _ in ()).throw(OSError("interrupted")),
    )
    with pytest.raises(OSError):
        write_completion(marker, result)
    assert read_completion(marker, report) is None
    assert (marker.parent / result["attempt"]).exists()
    monkeypatch.setattr(silver_completion.os, "replace", replace)
    write_completion(marker, result)
    assert read_completion(marker, report) == result


@pytest.mark.parametrize("mutation", ["traversal", "missing_table", "metadata"])
def test_invalid_manifest_is_not_success(completion, mutation):
    marker, report, result = completion
    if mutation == "traversal":
        result["attempt"] = "../outside"
    elif mutation == "missing_table":
        result["parquet_files"] = {}
    else:
        result["validation"] = {"valid": False}
    marker.write_text(json.dumps(result))
    assert read_completion(marker, report) is None


def test_unlisted_parquet_refused(completion):
    marker, report, result = completion
    write_completion(marker, result)
    (marker.parent / result["attempt"] / "customers" / "extra.parquet").write_bytes(
        b"x"
    )
    with pytest.raises(ValueError, match="changed"):
        read_completion(marker, report)
