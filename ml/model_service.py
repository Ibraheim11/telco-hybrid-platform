"""Load trusted local fitted artifacts; validate inputs and predict without fitting."""

import argparse
import json
import math
import pickle
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
import sklearn
from threadpoolctl import threadpool_limits

from app.config import FEATURES, ROOT
from ml.artifacts import resolve
from ml.data import validate_features


def risk_level(probability):
    if not math.isfinite(probability) or not 0 <= probability <= 1:
        raise ValueError("churn_probability must be finite and between 0 and 1")
    # Match the assignment's existing PostgreSQL/API category spelling.
    return "Low" if probability < 0.30 else "Medium" if probability < 0.70 else "High"


class ModelService:
    """Only load files created by this trusted local project's publisher."""

    def __init__(self, artifact_dir=None, *, candidate_manifest=None):
        run, manifest = resolve(
            Path(artifact_dir) if artifact_dir else ROOT / "artifacts",
            candidate_manifest,
        )
        try:
            bundle = joblib.load(run / "churn_model.joblib")
            metadata = bundle["metadata"]
            self.pipeline = bundle["pipeline"]
            if (
                metadata["format_version"] != 1
                or metadata["features"] != list(FEATURES)
                or metadata["model_version"] != manifest["model_version"]
                or metadata["versions"]["scikit-learn"] != sklearn.__version__
                or list(self.pipeline.feature_names_in_) != list(FEATURES)
                or list(self.pipeline.classes_) != [0, 1]
            ):
                raise ValueError(
                    "Artifact feature, class or scikit-learn version mismatch"
                )
            self.threshold = float(metadata["prediction_threshold"])
            if not 0 < self.threshold < 1:
                raise ValueError("Invalid artifact prediction threshold")
            self.metadata = metadata
        except (
            KeyError,
            TypeError,
            AttributeError,
            ValueError,
            ImportError,
            EOFError,
            pickle.UnpicklingError,
        ) as exc:
            raise ValueError(
                f"Incompatible trusted local model artifact: {exc}"
            ) from exc

    def predict_batch(self, records):
        if (
            not isinstance(records, list)
            or not records
            or not all(isinstance(r, dict) for r in records)
        ):
            raise ValueError("Expected a nonempty list of feature objects")
        for row in records:
            if set(row) != set(FEATURES):
                raise ValueError(
                    "Each input must contain exactly the 12 model features"
                )
        frame = validate_features(pd.DataFrame(records))
        with threadpool_limits(limits=1):
            probabilities = self.pipeline.predict_proba(frame)[:, 1]
        if (
            not np.isfinite(probabilities).all()
            or ((probabilities < 0) | (probabilities > 1)).any()
        ):
            raise ValueError("Model returned invalid probabilities")
        return [
            {
                "prediction": int(p >= self.threshold),
                "churn_probability": float(p),
                "risk_level": risk_level(float(p)),
            }
            for p in probabilities
        ]

    def predict(self, record):
        return self.predict_batch([record])[0]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        type=Path,
        required=True,
        help="Trusted JSON object or array with exactly 12 feature values",
    )
    parser.add_argument("--artifact-dir", type=Path, default=ROOT / "artifacts")
    args = parser.parse_args()
    records = json.loads(args.input.read_text())
    service = ModelService(args.artifact_dir)
    result = (
        service.predict(records)
        if isinstance(records, dict)
        else service.predict_batch(records)
    )
    print(json.dumps(result, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
