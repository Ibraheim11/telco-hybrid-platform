"""Train-fold-only numeric Filter/Wrapper/Embedded comparison; no holdout access."""

import warnings

import numpy as np
from sklearn.base import clone
from sklearn.compose import ColumnTransformer
from sklearn.feature_selection import RFE, SelectFromModel, SelectKBest, f_classif
from sklearn.linear_model import LogisticRegression
from sklearn.model_selection import StratifiedKFold, cross_validate, train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler
from threadpoolctl import threadpool_limits

from app.config import CATEGORICAL, NUMERIC
from scripts.validate_dataset import CATEGORIES

METHODS = ("filter", "wrapper", "embedded")
SEED = 42


def finite_f_classif(x, y):
    # Constant numeric columns can occur in small folds. Give them zero score.
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", RuntimeWarning)
        warnings.filterwarnings("ignore", message="Features .* are constant")
        scores, pvalues = f_classif(x, y)
    return np.nan_to_num(scores, nan=0, posinf=np.finfo(float).max), np.nan_to_num(
        pvalues, nan=1
    )


def classifier(seed=SEED, penalty="l2"):
    return LogisticRegression(
        solver="liblinear",
        penalty=penalty,
        C=1.0,
        class_weight="balanced",
        max_iter=1000,
        random_state=seed,
    )


def make_pipeline(method, seed=SEED):
    if method == "filter":
        selector = SelectKBest(finite_f_classif, k=5)
    elif method == "wrapper":
        selector = RFE(classifier(seed), n_features_to_select=5, step=2)
    elif method == "embedded":
        selector = SelectFromModel(
            classifier(seed, "l1"), threshold=-np.inf, max_features=5
        )
    else:
        raise ValueError(f"Unknown selection method: {method}")
    numeric = Pipeline([("scale", StandardScaler()), ("select", selector)])
    preprocess = ColumnTransformer(
        [
            ("numeric", numeric, list(NUMERIC)),
            (
                "categorical",
                OneHotEncoder(
                    categories=[sorted(CATEGORIES[k]) for k in CATEGORICAL],
                    handle_unknown="error",
                    sparse_output=False,
                ),
                list(CATEGORICAL),
            ),
        ],
        remainder="drop",
        verbose_feature_names_out=True,
    )
    return Pipeline([("preprocess", preprocess), ("classifier", classifier(seed))])


def split_indices(y, seed=SEED):
    counts = np.bincount(np.asarray(y, dtype=int), minlength=2)
    if len(counts) != 2 or min(counts) < 4:
        raise ValueError(
            (
                "Need at least four customers per class for stratified "
                "holdout and train-fold selection"
            )
        )
    train, test = train_test_split(
        np.arange(len(y)), test_size=0.2, stratify=y, random_state=seed
    )
    if min(np.bincount(np.asarray(y)[train], minlength=2)) < 3:
        raise ValueError("Insufficient training minority samples for selection CV")
    return train, test


def selected_mapping(pipeline):
    pre = pipeline.named_steps["preprocess"]
    mask = pre.named_transformers_["numeric"].named_steps["select"].get_support()
    numeric = [name for name, keep in zip(NUMERIC, mask) if keep]
    encoded = pre.get_feature_names_out().tolist()
    categorical = (
        pre.named_transformers_["categorical"]
        .get_feature_names_out(CATEGORICAL)
        .tolist()
    )
    return {
        "selected_numeric_original_features": numeric,
        "selected_original_features": [*CATEGORICAL, *numeric],
        "encoded_feature_columns": encoded,
        "categorical_encoded_columns": categorical,
        "categorical_original_features": list(CATEGORICAL),
    }


def compare_methods(x_train, y_train, seed=SEED):
    minority = int(min(np.bincount(y_train, minlength=2)))
    if minority < 3:
        raise ValueError("Need at least three training samples per class for CV")
    folds = min(3, minority)
    cv = StratifiedKFold(n_splits=folds, shuffle=True, random_state=seed)
    comparisons = []
    with threadpool_limits(limits=1):
        for method in METHODS:
            results = cross_validate(
                make_pipeline(method, seed),
                x_train,
                y_train,
                cv=cv,
                scoring={
                    "average_precision": "average_precision",
                    "roc_auc": "roc_auc",
                    "f1": "f1",
                },
                n_jobs=1,
                error_score="raise",
                return_estimator=True,
            )
            comparisons.append(
                {
                    "method": method,
                    "cv_average_precision_mean": float(
                        np.mean(results["test_average_precision"])
                    ),
                    "cv_average_precision_std": float(
                        np.std(results["test_average_precision"])
                    ),
                    "cv_roc_auc_mean": float(np.mean(results["test_roc_auc"])),
                    "cv_f1_mean": float(np.mean(results["test_f1"])),
                    "fold_average_precision": results[
                        "test_average_precision"
                    ].tolist(),
                    "fold_selected_features": [
                        selected_mapping(est) for est in results["estimator"]
                    ],
                }
            )
    winner = max(comparisons, key=lambda item: item["cv_average_precision_mean"])[
        "method"
    ]
    return {
        "seed": seed,
        "folds": folds,
        "criterion": (
            "highest mean train-CV average precision; ties use "
            "Filter, Wrapper, Embedded order"
        ),
        "categorical_policy": (
            "All three categoricals retained; vocabulary fixed by " "source contract"
        ),
        "numeric_policy": (
            "Select five of nine numeric features; scaling and "
            "selectors refitted in every training fold"
        ),
        "methods": comparisons,
        "winner": winner,
    }, clone(make_pipeline(winner, seed))
