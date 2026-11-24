# ruff: noqa: E402
"""Focused contracts, leakage, selection, artifact and fitted-only inference checks."""

from datetime import date

import pytest

np = pytest.importorskip("numpy")
pd = pytest.importorskip("pandas")
pytest.importorskip("sklearn")

from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from app.config import FEATURES, NUMERIC
from ml import artifacts
from ml.data import validate_features, validate_gold
from ml.feature_selection import (
    compare_methods,
    make_pipeline,
    selected_mapping,
    split_indices,
)
from ml.model_service import ModelService, risk_level
from ml.train import evaluate, train


@pytest.fixture
def gold():
    rows = []
    for i in range(80):
        label = int(i % 4 == 0)
        rows.append(
            {
                "customer_id": i + 1,
                "snapshot_date": date(2026, 11, 10),
                "region": ["Cairo", "Alex", "Delta", "UpperEgypt"][i % 4],
                "plan_type": ["Basic", "Plus", "Premium"][i % 3],
                "contract_type": ["Annual", "Monthly"][i % 2],
                "age": 25 + i % 40,
                "tenure_months": 1 + i % 24,
                "monthly_fee": 100 + i % 50,
                "autopay": i % 2,
                "avg_daily_minutes": 10 + i % 20,
                "avg_daily_data_gb": 0.1 + i % 7,
                "support_calls_30d": label * 3 + i % 2,
                "late_payments_30d": label,
                "days_since_last_activity": i % 31,
                "churned": label,
            }
        )
    return pd.DataFrame(rows)


@pytest.fixture
def fitted(gold, tmp_path):
    pipeline, metrics, selection = train(gold, tmp_path)
    return gold, tmp_path, pipeline, metrics, selection


def test_exact_feature_contract(gold):
    x, y = validate_gold(gold)
    assert list(x) == list(FEATURES) and len(x.columns) == 12
    assert not {"customer_id", "snapshot_date", "churned"} & set(x.columns)
    assert set(y) == {0, 1}


@pytest.mark.parametrize("kind", ["duplicate", "label", "snapshot"])
def test_invalid_gold(gold, kind):
    if kind == "duplicate":
        gold.loc[1, "customer_id"] = gold.loc[0, "customer_id"]
    elif kind == "label":
        gold.loc[1, "churned"] = 2
    else:
        gold.loc[1, "snapshot_date"] = None
    with pytest.raises(ValueError):
        validate_gold(gold)


@pytest.mark.parametrize(
    "key,value",
    [
        ("region", "Elsewhere"),
        ("region", None),
        ("age", -1),
        ("age", 3.5),
        ("age", "35"),
        ("monthly_fee", float("nan")),
        ("avg_daily_data_gb", float("inf")),
        ("autopay", 2),
        ("autopay", True),
        ("support_calls_30d", None),
    ],
)
def test_bad_inputs(gold, key, value):
    x = gold.loc[:, list(FEATURES)].astype(object)
    x.loc[0, key] = value
    with pytest.raises(ValueError):
        validate_features(x)


@pytest.mark.parametrize("extra", ["customer_id", "snapshot_date", "churned"])
def test_metadata_rejected_at_inference(gold, extra):
    x = gold.loc[:, list(FEATURES)].copy()
    x[extra] = 1
    with pytest.raises(ValueError, match="12 features"):
        validate_features(x)


def test_missing_feature(gold):
    with pytest.raises(ValueError):
        validate_features(gold.loc[:, list(FEATURES)].drop(columns="region"))


@pytest.mark.parametrize(
    "p,level",
    [
        (0, "Low"),
        (0.299999, "Low"),
        (0.3, "Medium"),
        (0.699999, "Medium"),
        (0.7, "High"),
        (1, "High"),
    ],
)
def test_risk_boundaries(p, level):
    assert risk_level(p) == level


@pytest.mark.parametrize("p", [-0.1, 1.1, float("nan"), float("inf")])
def test_invalid_probability(p):
    with pytest.raises(ValueError):
        risk_level(p)


def test_split_is_reproducible_and_disjoint(gold):
    _, y = validate_gold(gold)
    a, b = split_indices(y)
    c, d = split_indices(y)
    assert np.array_equal(a, c) and np.array_equal(b, d)
    assert not set(a) & set(b) and len(a) + len(b) == len(y)
    assert min(np.bincount(y[b])) > 0


@pytest.mark.parametrize("y", [[0] * 20, [0] * 20 + [1] * 3, [0, 1], [0] * 3 + [1] * 3])
def test_insufficient_class_counts_fail(y):
    with pytest.raises(ValueError, match="four"):
        split_indices(np.array(y))


def test_minimum_supported_class_distribution():
    y = np.array([0] * 4 + [1] * 4)
    a, b = split_indices(y)
    assert min(np.bincount(y[a])) == 3 and min(np.bincount(y[b])) == 1


def test_selection_and_scaling_are_fitted_inside_folds(gold, monkeypatch):
    x, y = validate_gold(gold)
    a, b = split_indices(y)
    observed = []
    original = StandardScaler.fit

    def record(self, values, *args, **kwargs):
        observed.append(len(values))
        return original(self, values, *args, **kwargs)

    monkeypatch.setattr(StandardScaler, "fit", record)
    report, _ = compare_methods(x.iloc[a], y[a])
    assert len(observed) == 9 and max(observed) < len(a)
    assert {m["method"] for m in report["methods"]} == {"filter", "wrapper", "embedded"}
    assert all(len(m["fold_selected_features"]) == 3 for m in report["methods"])
    assert all(
        len(f["selected_numeric_original_features"]) == 5
        for m in report["methods"]
        for f in m["fold_selected_features"]
    )


def test_holdout_outlier_never_fitted(gold, tmp_path, monkeypatch):
    _, y = validate_gold(gold)
    a, b = split_indices(y)
    gold.loc[b, "age"] = 30000
    observed = []
    original = StandardScaler.fit

    def record(self, values, *args, **kwargs):
        observed.append(float(values["age"].max()))
        return original(self, values, *args, **kwargs)

    monkeypatch.setattr(StandardScaler, "fit", record)
    pipeline, metrics, _ = train(gold, tmp_path)
    assert observed and max(observed) < 30000
    assert np.allclose(
        pipeline.named_steps["preprocess"]
        .named_transformers_["numeric"]
        .named_steps["scale"]
        .mean_,
        gold.iloc[a][list(NUMERIC)].mean(),
    )
    assert set(metrics["metadata"]["split"]["train_customer_ids"]).isdisjoint(
        metrics["metadata"]["split"]["test_customer_ids"]
    )


def test_roundtrip_no_inference_fit_and_batch_equality(fitted, monkeypatch):
    gold, path, pipeline, metrics, selection = fitted

    def no_fit(*args, **kwargs):
        pytest.fail("Inference must never fit")

    monkeypatch.setattr(Pipeline, "fit", no_fit)
    service = ModelService(path)
    x, _ = validate_gold(gold)
    records = x.to_dict(orient="records")
    output = service.predict_batch(records)
    assert output[0] == service.predict(records[0])
    assert np.array_equal(
        pipeline.predict_proba(x)[:, 1], [r["churn_probability"] for r in output]
    )
    assert selection["test_used_for_selection"] is False
    mapping = selected_mapping(pipeline)
    assert len(mapping["selected_numeric_original_features"]) == 5
    assert len(mapping["encoded_feature_columns"]) == 14
    assert all(
        0 <= r["churn_probability"] <= 1
        and r["prediction"] == int(r["churn_probability"] >= 0.5)
        for r in output
    )
    assert metrics["metadata"]["prediction_threshold"] == 0.5


def test_reproducible_fit(gold):
    x, y = validate_gold(gold)
    a, _ = split_indices(y)
    first = make_pipeline("wrapper").fit(x.iloc[a], y[a])
    second = make_pipeline("wrapper").fit(x.iloc[a], y[a])
    assert np.array_equal(first.predict_proba(x), second.predict_proba(x))


def test_missing_artifacts(tmp_path):
    with pytest.raises(ValueError, match="Missing"):
        ModelService(tmp_path)


def test_tampered_model_refused(fitted):
    _, path, _, _, _ = fitted
    run, _ = artifacts.resolve(path)
    with (run / "churn_model.joblib").open("ab") as stream:
        stream.write(b"changed")
    with pytest.raises(ValueError, match="checksum"):
        ModelService(path)


def test_interrupted_publication_keeps_prior_model(fitted, monkeypatch):
    gold, path, pipeline, metrics, selection = fitted
    committed = (path / "current.json").read_bytes()
    replace = artifacts.os.replace

    def interrupt(source, destination):
        if destination.parent == path and destination.name == "metrics.json":
            raise OSError("interrupted")
        return replace(source, destination)

    monkeypatch.setattr(artifacts.os, "replace", interrupt)
    with pytest.raises(OSError):
        artifacts.publish(
            path,
            {"pipeline": pipeline, "metadata": metrics["metadata"]},
            metrics,
            selection,
        )
    assert (path / "current.json").read_bytes() == committed
    assert ModelService(path).predict(validate_gold(gold)[0].iloc[0].to_dict())


def test_incompatible_metadata(fitted):
    _, path, pipeline, metrics, selection = fitted
    metadata = {**metrics["metadata"], "features": ["churned"]}
    artifacts.publish(
        path, {"pipeline": pipeline, "metadata": metadata}, metrics, selection
    )
    with pytest.raises(ValueError, match="mismatch"):
        ModelService(path)


def test_metrics_undefined_areas_and_half_threshold():
    metrics = evaluate(np.array([0, 0]), np.array([0.5, 0.1]))
    assert metrics["roc_auc"] is None and metrics["pr_auc"] is None
    assert metrics["confusion_matrix"] == [[1, 1], [0, 0]]


@pytest.mark.parametrize("failure", ["reload", "probability", "prediction"])
def test_failed_training_candidate_cannot_become_active(fitted, monkeypatch, failure):
    import importlib

    training = importlib.import_module("ml.train")
    gold, path, _, _, _ = fitted
    committed = (path / "current.json").read_bytes()
    mirrors = {name: (path / name).read_bytes() for name in artifacts.FILES}
    old_run, _ = artifacts.resolve(path)
    old_files = {file.name: file.read_bytes() for file in old_run.iterdir()}
    old_runs = set((path / "runs").iterdir())
    example = validate_gold(gold)[0].iloc[0].to_dict()
    prior_output = ModelService(path).predict(example)

    class FailedCandidate(ModelService):
        def __init__(self, directory, *, candidate_manifest):
            assert (path / "current.json").read_bytes() == committed
            super().__init__(directory, candidate_manifest=candidate_manifest)
            if failure == "reload":
                raise ValueError("injected candidate reload failure")

        def predict_batch(self, records):
            output = super().predict_batch(records)
            if failure == "probability":
                output[0]["churn_probability"] = (
                    0.0 if output[0]["churn_probability"] != 0.0 else 1.0
                )
            else:
                output[0]["prediction"] = 1 - output[0]["prediction"]
            return output

    monkeypatch.setattr(training, "ModelService", FailedCandidate)
    with pytest.raises((ValueError, RuntimeError), match="reload"):
        training.train(gold, path)
    assert (path / "current.json").read_bytes() == committed
    assert all((path / name).read_bytes() == data for name, data in mirrors.items())
    assert all(
        (old_run / name).read_bytes() == data for name, data in old_files.items()
    )
    assert len(set((path / "runs").iterdir()) - old_runs) == 1
    assert ModelService(path).predict(example) == prior_output


def test_candidate_reload_precedes_successful_activation(fitted):
    gold, path, pipeline, metrics, selection = fitted
    committed = (path / "current.json").read_bytes()
    records = validate_gold(gold)[0].to_dict(orient="records")
    expected = ModelService(path).predict_batch(records)
    verified = []

    def verify(manifest):
        assert (path / "current.json").read_bytes() == committed
        assert (
            ModelService(path, candidate_manifest=manifest).predict_batch(records)
            == expected
        )
        verified.append(manifest)

    manifest = artifacts.publish(
        path,
        {"pipeline": pipeline, "metadata": metrics["metadata"]},
        metrics,
        selection,
        verify_candidate=verify,
    )
    assert verified == [manifest]
    assert artifacts.resolve(path)[1] == manifest
    assert (path / "current.json").read_bytes() != committed
    assert ModelService(path).predict_batch(records) == expected


def test_failed_manifest_replace_keeps_prior_active_model(fitted, monkeypatch):
    gold, path, pipeline, metrics, selection = fitted
    committed = (path / "current.json").read_bytes()
    example = validate_gold(gold)[0].iloc[0].to_dict()
    prior_output = ModelService(path).predict(example)
    replace = artifacts.os.replace
    verified = []

    def verify(manifest):
        ModelService(path, candidate_manifest=manifest).predict(example)
        verified.append(manifest)

    def interrupt(source, destination):
        if destination == path / "current.json":
            raise OSError("injected activation failure")
        return replace(source, destination)

    monkeypatch.setattr(artifacts.os, "replace", interrupt)
    with pytest.raises(OSError, match="activation"):
        artifacts.publish(
            path,
            {"pipeline": pipeline, "metadata": metrics["metadata"]},
            metrics,
            selection,
            verify_candidate=verify,
        )
    assert len(verified) == 1
    assert (path / "current.json").read_bytes() == committed
    assert ModelService(path).predict(example) == prior_output
