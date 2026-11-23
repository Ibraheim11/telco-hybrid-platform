"""Validate completion records and publish them atomically without deleting attempts."""

import json
import os
import re
from pathlib import Path
from uuid import uuid4

from scripts.validate_dataset import file_hash


def read_completion(marker: Path, report: dict):
    """Preserve malformed/partial markers; refuse changed completed output."""
    if not marker.exists():
        return None
    try:
        result = json.loads(marker.read_text(encoding="utf-8"))
        if not isinstance(result, dict):
            raise ValueError("Expected completion object")
        attempt_name = result.get("attempt", "")
        if not isinstance(attempt_name, str) or not re.fullmatch(
            r"attempt-[0-9a-f]{32}", attempt_name
        ):
            raise ValueError("Invalid attempt name")
        counts = result.get("counts")
        if not isinstance(counts, dict) or not all(
            key in counts for key in ("customers", "customer_days", "events")
        ):
            raise ValueError("Missing counts")
        if result.get("validation") != report:
            raise ValueError("Validation metadata differs")
        files = result.get("parquet_files")
        if not isinstance(files, dict) or not files:
            raise ValueError("Missing output checksums")
        for relative, digest in files.items():
            parts = relative.split("/")
            if (
                len(parts) != 2
                or parts[0] not in {"customers", "daily_activity"}
                or not parts[1].endswith(".parquet")
                or "\\" in relative
                or not re.fullmatch(r"[0-9a-f]{64}", str(digest))
            ):
                raise ValueError("Unsafe output checksum entry")
        if {name.split("/")[0] for name in files} != {"customers", "daily_activity"}:
            raise ValueError("Missing output table")
    except (ValueError, UnicodeError):
        # Keep the invalid record for diagnosis, then let the caller build a new
        # attempt. Never infer success from a temporary or incomplete record.
        os.replace(marker, marker.with_name(f"completed-invalid-{uuid4().hex}.json"))
        return None
    attempt = marker.parent / attempt_name
    expected = {attempt / name for name in files}
    actual = set(attempt.rglob("*.parquet"))
    if (
        attempt.is_symlink()
        or expected != actual
        or any(
            not path.resolve().is_relative_to(attempt.resolve())
            or path.is_symlink()
            or file_hash(path) != files[path.relative_to(attempt).as_posix()]
            for path in expected
        )
    ):
        raise ValueError("Existing Silver output changed; refusing reuse")
    return result


def write_completion(marker: Path, result: dict):
    """Flush a unique sibling before atomic replacement on the same filesystem.

    Interrupted temporary files remain for diagnosis and are never read as
    completion records. The caller has already reconciled the Parquet output.
    """
    temporary = marker.with_name(f"completed-pending-{uuid4().hex}.json")
    with temporary.open("x", encoding="utf-8") as stream:
        json.dump(result, stream, indent=2, allow_nan=False)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, marker)
