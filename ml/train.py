"""Select on train-only CV, fit once, evaluate one holdout and publish artifacts."""

import argparse
import hashlib
import importlib.metadata
import json
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import numpy as np
from sklearn.metrics import (
    accuracy_score,
    auc,
    average_precision_score,
    confusion_matrix,
    f1_score,
    precision_recall_curve,
    precision_score,
    recall_score,
    roc_auc_score,
)
from threadpoolctl import threadpool_limits

from app.config import FEATURES, ROOT
from ml.artifacts import publish
from ml.data import describe_gold, load_gold, validate_gold
from ml.feature_selection import SEED, compare_methods, selected_mapping, split_indices
from ml.model_service import ModelService


def evaluate(y, probabilities, threshold=0.5):
    predictions = (probabilities >= threshold).astype(int)
    both = len(np.unique(y)) == 2
    precision, recall, _ = (
        precision_recall_curve(y, probabilities) if both else (None, None, None)
    )
    return {
        "accuracy": float(accuracy_score(y, predictions)),
        "precision": float(precision_score(y, predictions, zero_division=0)),
        "recall": float(recall_score(y, predictions, zero_division=0)),
        "f1": float(f1_score(y, predictions, zero_division=0)),
        "roc_auc": float(roc_auc_score(y, probabilities)) if both else None,
        "pr_auc": float(auc(recall, precision)) if both else None,
        "average_precision": (
            float(average_precision_score(y, probabilities)) if both else None
        ),
        "confusion_matrix": confusion_matrix(y, predictions, labels=[0, 1]).tolist(),
        "metric_notes": (
            "PR-AUC is trapezoidal precision-recall area; average "
            "precision is separate. ROC/PR areas null without both "
            "classes; undefined precision/recall/F1 use zero."
        ),
    }


def counts(y):
    return {str(k): int(v) for k, v in zip(*np.unique(y, return_counts=True))}


def train(frame, artifact_dir, seed=SEED):
    frame = frame.sort_values("customer_id").reset_index(drop=True)
    x, y = validate_gold(frame)
    train_idx, test_idx = split_indices(y, seed)
    x_train, y_train = x.iloc[train_idx], y[train_idx]
    selection, pipeline = compare_methods(x_train, y_train, seed)
    with threadpool_limits(limits=1):
        pipeline.fit(x_train, y_train)
        # Exactly one held-out probability computation, after winner selection.
        probabilities = pipeline.predict_proba(x.iloc[test_idx])[:, 1]
    metadata = {
        "format_version": 1,
        "model_version": f"churn-{uuid4().hex}",
        "trained_at_utc": datetime.now(timezone.utc).isoformat(),
        "seed": seed,
        "features": list(FEATURES),
        "prediction_threshold": 0.50,
        "risk_boundaries": {
            "Low": "p < 0.30",
            "Medium": "0.30 <= p < 0.70",
            "High": "p >= 0.70",
        },
        "versions": {
            name: importlib.metadata.version(name)
            for name in [
                "scikit-learn",
                "pandas",
                "numpy",
                "joblib",
                "threadpoolctl",
                "psycopg",
            ]
        },
        "gold": describe_gold(frame),
        "gold_fingerprint": hashlib.sha256(
            frame.to_json(orient="split", date_format="iso").encode()
        ).hexdigest(),
        "selected_method": selection["winner"],
        "selection": selected_mapping(pipeline),
        "split": {
            "strategy": (
                "stratified shuffled 80/20 customer split; sorted input;" " seed fixed"
            ),
            "train_rows": len(train_idx),
            "test_rows": len(test_idx),
            "train_classes": counts(y_train),
            "test_classes": counts(y[test_idx]),
            "train_customer_ids": frame.iloc[train_idx].customer_id.tolist(),
            "test_customer_ids": frame.iloc[test_idx].customer_id.tolist(),
        },
        "scope": (
            "Loaded Gold subset only; not full-dataset/production or"
            " temporal generalization evidence"
        ),
        "model": (
            "balanced L2 logistic regression; liblinear; C=1; "
            "max_iter=1000; single native thread"
        ),
    }
    metrics = {"metadata": metadata, "heldout": evaluate(y[test_idx], probabilities)}
    selection.update(
        model_version=metadata["model_version"],
        final_selected_features=selected_mapping(pipeline),
        train_rows=len(train_idx),
        test_used_for_selection=False,
    )
    # Fixed seeded holdout indices supply deterministic reload validation inputs.
    records = x.iloc[test_idx].to_dict(orient="records")

    def verify_candidate(manifest):
        service = ModelService(artifact_dir, candidate_manifest=manifest)
        output = service.predict_batch(records)
        reloaded = np.array([r["churn_probability"] for r in output])
        predictions = np.array([r["prediction"] for r in output])
        if not np.array_equal(probabilities, reloaded) or not np.array_equal(
            (probabilities >= metadata["prediction_threshold"]).astype(int),
            predictions,
        ):
            raise RuntimeError(
                "Artifact reload predictions differ from fitted pipeline"
            )

    publish(
        artifact_dir,
        {"pipeline": pipeline, "metadata": metadata},
        metrics,
        selection,
        verify_candidate=verify_candidate,
    )
    # Reuse already computed probabilities, do not reselect/evaluate another model.
    print(
        json.dumps(
            {
                "metadata": metadata,
                "heldout": metrics["heldout"],
                "reload_verified": True,
            },
            indent=2,
            allow_nan=False,
        )
    )
    return pipeline, metrics, selection


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact-dir", type=Path, default=ROOT / "artifacts")
    args = parser.parse_args()
    train(load_gold(), args.artifact_dir)


if __name__ == "__main__":
    main()
