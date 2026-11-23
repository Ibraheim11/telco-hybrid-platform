"""Immutable content-addressed Bronze copies with full collision preflight."""

import hashlib
import json
import shutil
from pathlib import Path

from scripts.validate_dataset import file_hash


def input_fingerprint(report: dict) -> str:
    payload = {name: info["sha256"] for name, info in sorted(report["files"].items())}
    return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()


def preserve_bronze(source: Path, bronze: Path, report: dict) -> Path:
    if not report["valid"]:
        raise ValueError("Refusing Bronze publication of invalid input")
    source, bronze = source.resolve(), bronze.resolve()
    if source == bronze or source in bronze.parents or bronze in source.parents:
        raise ValueError("Source and Bronze locations must not overlap")
    destination = bronze / input_fingerprint(report)
    # Validate all paths, inputs and existing copies before writing any member.
    for name, info in report["files"].items():
        if Path(name).name != name:
            raise ValueError("Unsafe source filename")
        original, target = source / name, destination / name
        if original.is_symlink() or file_hash(original) != info["sha256"]:
            raise ValueError(f"Source changed since validation: {name}")
        if target.exists() and (
            not target.is_file() or file_hash(target) != info["sha256"]
        ):
            raise FileExistsError(f"Refusing to replace Bronze file: {target}")
        if target.is_symlink() or not target.resolve().is_relative_to(bronze):
            raise ValueError("Unsafe Bronze destination")
    destination.mkdir(parents=True, exist_ok=True)
    for name, info in report["files"].items():
        original, target = source / name, destination / name
        if not target.exists():
            with original.open("rb") as reader, target.open("xb") as writer:
                shutil.copyfileobj(reader, writer, length=1024 * 1024)
        if file_hash(target) != info["sha256"] or file_hash(original) != info["sha256"]:
            raise ValueError(f"Source/Bronze checksum verification failed: {name}")
    return destination
