"""Versioned, atomic local artifact publication; no untrusted pickle inputs."""

import hashlib
import json
import os
from pathlib import Path
from uuid import uuid4

import joblib

FILES = ("churn_model.joblib", "metrics.json", "feature_selection.json")


def digest(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1048576), b""):
            h.update(block)
    return h.hexdigest()


def atomic_bytes(path, data):
    pending = path.with_name(f"{path.name}.pending-{uuid4().hex}")
    with pending.open("xb") as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(pending, path)


def publish(directory, bundle, metrics, selection, *, verify_candidate=None):
    directory = Path(directory)
    run_name = f"run-{uuid4().hex}"
    run = directory / "runs" / run_name
    run.mkdir(parents=True)
    pending = run / "model.pending"
    with pending.open("xb") as stream:
        joblib.dump(bundle, stream)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(pending, run / FILES[0])
    for name, value in zip(FILES[1:], [metrics, selection]):
        atomic_bytes(run / name, json.dumps(value, indent=2, allow_nan=False).encode())
    manifest = {
        "format_version": 1,
        "run": run_name,
        "model_version": bundle["metadata"]["model_version"],
        "files": {name: digest(run / name) for name in FILES},
    }
    encoded = json.dumps(manifest, indent=2).encode()
    atomic_bytes(run / "completed.json", encoded)
    # Verify the saved candidate without consulting or changing current.json.
    resolve(directory, manifest)
    if verify_candidate is not None:
        verify_candidate(manifest)
    # Refuse activation if validation altered any candidate file.
    resolve(directory, manifest)
    # Convenience mirrors; only current.json commits a coherent immutable bundle.
    for name in FILES:
        atomic_bytes(directory / name, (run / name).read_bytes())
    atomic_bytes(directory / "current.json", encoded)
    return manifest


def resolve(directory, candidate_manifest=None):
    directory = Path(directory)
    try:
        manifest = (
            json.loads((directory / "current.json").read_text())
            if candidate_manifest is None
            else candidate_manifest
        )
        name = manifest["run"]
        if (
            manifest.get("format_version") != 1
            or not isinstance(name, str)
            or not name.startswith("run-")
            or Path(name).name != name
        ):
            raise ValueError("Invalid artifact completion manifest")
        run = directory / "runs" / name
        if not run.resolve().is_relative_to(directory.resolve()) or run.is_symlink():
            raise ValueError("Unsafe artifact path")
        if json.loads((run / "completed.json").read_text()) != manifest:
            raise ValueError("Incomplete artifact publication")
        if set(manifest["files"]) != set(FILES) or any(
            digest(run / n) != h for n, h in manifest["files"].items()
        ):
            raise ValueError("Artifact checksum mismatch")
        return run, manifest
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise ValueError(
            f"Missing, incomplete or incompatible trusted local artifacts: {exc}"
        ) from exc
