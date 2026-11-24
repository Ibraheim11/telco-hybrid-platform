"""Serving contracts with serialized inference fixtures; no model training."""

import json
import os
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from threading import Event, Lock, Thread, get_ident

import numpy as np
import psycopg
import pytest
import sklearn
from fastapi.testclient import TestClient
from threadpoolctl import threadpool_info, threadpool_limits

from app import main
from app.config import FEATURES
from ml.artifacts import publish

FEATURE_ROW = {
    "region": "Cairo",
    "plan_type": "Basic",
    "contract_type": "Monthly",
    "age": 35,
    "tenure_months": 12,
    "monthly_fee": 200.0,
    "autopay": 1,
    "avg_daily_minutes": 10.0,
    "avg_daily_data_gb": 2.0,
    "support_calls_30d": 2,
    "late_payments_30d": 0,
    "days_since_last_activity": 1,
}


class InferenceFixture:
    feature_names_in_ = FEATURES
    classes_ = [0, 1]

    def __init__(self, probability):
        self.probability = probability

    def fit(self, *args, **kwargs):
        pytest.fail("Inference must never fit")

    def predict_proba(self, frame):
        assert tuple(frame.columns) == FEATURES
        assert all(dtype.kind in "fi" for dtype in frame.dtypes[3:])
        return np.array([[1 - self.probability, self.probability]])


def activate(path, probability=0.7, version="fixture-v1", **metadata):
    return publish(
        path,
        {
            "pipeline": InferenceFixture(probability),
            "metadata": {
                "format_version": 1,
                "features": list(FEATURES),
                "model_version": version,
                "prediction_threshold": 0.6,
                "versions": {"scikit-learn": sklearn.__version__},
                **metadata,
            },
        },
        {},
        {},
    )


@pytest.fixture
def client(tmp_path):
    activate(tmp_path)
    return TestClient(main.create_app(artifact_dir=tmp_path))


@pytest.mark.parametrize(
    "p,prediction,risk",
    [
        (0, 0, "Low"),
        (0.299999, 0, "Low"),
        (0.3, 0, "Medium"),
        (0.599999, 0, "Medium"),
        (0.6, 1, "Medium"),
        (0.699999, 1, "Medium"),
        (0.7, 1, "High"),
        (1, 1, "High"),
    ],
)
def test_prediction_boundaries(tmp_path, monkeypatch, p, prediction, risk):
    activate(tmp_path, p)
    monkeypatch.setattr(main, "read_recent", lambda limit: pytest.fail("No DB access"))
    response = TestClient(main.create_app(artifact_dir=tmp_path)).post(
        "/predict", json=dict(reversed(list(FEATURE_ROW.items())))
    )
    assert response.status_code == 200
    assert response.json() == {
        "prediction": prediction,
        "churn_probability": p,
        "risk_level": risk,
    }


@pytest.mark.parametrize("key", FEATURES)
def test_missing_fields(client, key):
    row = {k: v for k, v in FEATURE_ROW.items() if k != key}
    assert client.post("/predict", json=row).status_code == 422


@pytest.mark.parametrize("key", ["customer_id", "snapshot_date", "churned", "unknown"])
def test_extra_fields(client, key):
    assert client.post("/predict", json={**FEATURE_ROW, key: 1}).status_code == 422


@pytest.mark.parametrize(
    "key,value",
    [
        ("region", "cairo"),
        ("plan_type", "Other"),
        ("contract_type", "Other"),
        ("age", -1),
        ("age", 10**400),
        ("age", 1.5),
        ("age", "35"),
        ("age", True),
        ("monthly_fee", "200"),
        ("monthly_fee", None),
        ("autopay", 2),
        ("autopay", False),
        ("support_calls_30d", 0.5),
        ("tenure_months", -1),
        ("avg_daily_minutes", -1),
        ("avg_daily_data_gb", -1),
        ("late_payments_30d", -1),
        ("days_since_last_activity", -1),
        ("region", 1),
        ("monthly_fee", float("nan")),
        ("monthly_fee", float("inf")),
        ("monthly_fee", -float("inf")),
    ],
)
def test_invalid_values(client, key, value):
    response = client.post(
        "/predict",
        content=json.dumps({**FEATURE_ROW, key: value}),
        headers={"Content-Type": "application/json"},
    )
    assert response.status_code == 422


def test_integral_float_matches_shared_contract(client):
    assert client.post("/predict", json={**FEATURE_ROW, "age": 35.0}).status_code == 200
    schema = client.get("/openapi.json").json()["components"]["schemas"][
        "PredictionRequest"
    ]
    assert list(schema["properties"]) == list(FEATURES)
    assert len(schema["required"]) == 12
    assert schema["additionalProperties"] is False


def test_reload_reuse_and_no_stale_fallback(client, tmp_path, monkeypatch):
    original = main.ModelService
    calls = []

    def load(*args, **kwargs):
        calls.append(1)
        return original(*args, **kwargs)

    monkeypatch.setattr(main, "ModelService", load)
    for _ in range(2):
        assert client.post("/predict", json=FEATURE_ROW).json()["risk_level"] == "High"
    assert len(calls) == 1
    manifest = activate(tmp_path, 0.1, "fixture-v2")
    assert client.post("/predict", json=FEATURE_ROW).json()["risk_level"] == "Low"
    assert len(calls) == 2
    (tmp_path / "runs" / manifest["run"] / "churn_model.joblib").write_bytes(b"corrupt")
    response = client.post("/predict", json=FEATURE_ROW)
    assert response.status_code == 503
    assert response.json() == {"detail": "Model inference unavailable"}


@pytest.mark.parametrize(
    "kind", ["missing", "corrupt", "version", "features", "threshold"]
)
def test_bad_artifacts(tmp_path, monkeypatch, kind):
    if kind != "missing":
        metadata = {}
        if kind == "version":
            metadata["versions"] = {"scikit-learn": "incompatible"}
        if kind == "features":
            metadata["features"] = []
        if kind == "threshold":
            metadata["prediction_threshold"] = float("nan")
        manifest = activate(tmp_path, **metadata)
        if kind == "corrupt":
            (tmp_path / "runs" / manifest["run"] / "metrics.json").write_text("broken")
    monkeypatch.setattr(main, "read_recent", lambda limit: [])
    client = TestClient(main.create_app(artifact_dir=tmp_path))
    assert client.post("/predict", json=FEATURE_ROW).status_code == 503
    response = client.get("/health")
    assert response.status_code == 503
    assert response.json() == {
        "status": "unavailable",
        "model": "unavailable",
        "database": "ready",
    }


def test_health_ready_and_database_failure(client, monkeypatch):
    monkeypatch.setattr(main, "read_recent", lambda limit: [])
    assert client.get("/health").json() == {
        "status": "ready",
        "model": "ready",
        "database": "ready",
    }
    assert client.get("/health").status_code == 200

    def fail(limit):
        raise psycopg.OperationalError("password=secret private-host")

    monkeypatch.setattr(main, "read_recent", fail)
    response = client.get("/health")
    assert response.status_code == 503
    assert response.json()["database"] == "unavailable"
    response = client.get("/predictions/recent")
    assert response.status_code == 503
    assert "secret" not in response.text
    assert "private-host" not in response.text


@pytest.mark.parametrize("limit", ["0", "101", "-1", "1.5", "bad"])
def test_limits(client, limit):
    assert client.get("/predictions/recent", params={"limit": limit}).status_code == 422


def test_recent_query_and_empty(client, monkeypatch):
    calls = []
    rows = []

    class Connection:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def execute(self, sql, params):
            calls.append((sql, params))
            return self

        def fetchall(self):
            return rows

    def connect(**kwargs):
        assert kwargs["connect_timeout"] == 3
        assert "default_transaction_read_only=on" in kwargs["options"]
        assert "statement_timeout=3000" in kwargs["options"]
        return Connection()

    monkeypatch.setenv("POSTGRES_PASSWORD", "unit-fixture")
    monkeypatch.setattr(main.psycopg, "connect", connect)
    assert client.get("/predictions/recent").json() == []
    rows.append(
        {
            "customer_id": 1,
            "churn_probability": 0.7,
            "risk_level": "High",
            "model_version": "stored-v1",
            "updated_at": datetime(2026, 1, 1, tzinfo=UTC),
        }
    )
    response = client.get("/predictions/recent?limit=1")
    assert response.status_code == 200
    assert response.json()[0]["updated_at"].endswith("Z")
    assert response.json()[0]["model_version"] == "stored-v1"
    assert calls == [(main.RECENT_SQL, (20,)), (main.RECENT_SQL, (1,))]
    assert "ORDER BY updated_at DESC, customer_id ASC" in main.RECENT_SQL
    rows[0]["updated_at"] = datetime(2026, 1, 1)
    assert client.get("/predictions/recent").status_code == 503


def test_actual_connection_failure(client, monkeypatch, tmp_path):
    monkeypatch.setenv("POSTGRES_PASSWORD", "private-secret")
    monkeypatch.setenv("POSTGRES_HOST", str(tmp_path))
    response = client.get("/predictions/recent")
    assert response.status_code == 503
    assert "private-secret" not in response.text


@pytest.mark.postgres
def test_real_postgres_read_only(client):
    if os.environ.get("TELCO_TEST_API_POSTGRES") != "1":
        pytest.skip("Requires fresh disposable PostgreSQL with explicit settings")
    from dataclasses import asdict

    from app.config import DatabaseSettings

    with psycopg.connect(**asdict(DatabaseSettings.from_env()), autocommit=True) as db:
        assert (
            db.execute("SELECT to_regclass('serving.predictions')").fetchone()[0]
            is None
        )
        db.execute((Path(__file__).resolve().parents[1] / "infra/init.sql").read_text())
        assert client.get("/predictions/recent").json() == []
        db.execute(
            """INSERT INTO raw.customers
                   SELECT i, 35, 'Cairo', 'Basic', 'Monthly', 12, 200, 1, 0
                   FROM generate_series(1,3) AS i"""
        )
        db.execute(
            """INSERT INTO serving.predictions
                   SELECT i, 0.7, 'High', 'stored-v1', '2026-01-01T00:00:00Z'
                   FROM generate_series(1,3) AS i"""
        )
        before = db.execute(
            "SELECT * FROM serving.predictions ORDER BY customer_id"
        ).fetchall()
        assert client.get("/health").status_code == 200
        result = client.get("/predictions/recent?limit=2")
        assert result.status_code == 200
        assert [r["customer_id"] for r in result.json()] == [1, 2]
        assert client.post("/predict", json=FEATURE_ROW).status_code == 200
        assert (
            db.execute(
                "SELECT * FROM serving.predictions ORDER BY customer_id"
            ).fetchall()
            == before
        )


def test_recent_independent_of_model(tmp_path, monkeypatch):
    monkeypatch.setattr(main, "read_recent", lambda limit: [])
    client = TestClient(main.create_app(artifact_dir=tmp_path))
    assert client.get("/predictions/recent?limit=100").json() == []
    assert client.post("/predict", json=FEATURE_ROW).status_code == 503


def test_both_dependencies_unavailable(tmp_path, monkeypatch):
    monkeypatch.delenv("POSTGRES_PASSWORD", raising=False)
    client = TestClient(main.create_app(artifact_dir=tmp_path))
    response = client.get("/health")
    assert response.status_code == 503
    assert response.json() == {
        "status": "unavailable",
        "model": "unavailable",
        "database": "unavailable",
    }


def test_malformed_json(client):
    assert (
        client.post(
            "/predict", content="{", headers={"Content-Type": "application/json"}
        ).status_code
        == 422
    )


@pytest.mark.parametrize("generation", ["same", "reload", "separate_app"])
@pytest.mark.parametrize("fail_first", [False, True])
def test_concurrent_native_inference(tmp_path, monkeypatch, generation, fail_first):
    """Real native BLAS limits, with an observable real lock and bounded events."""
    from sklearn.pipeline import Pipeline

    import ml.artifacts
    import ml.model_service
    import ml.train

    activate(tmp_path)
    first_client = TestClient(main.create_app(artifact_dir=tmp_path))
    second_client = (
        TestClient(main.create_app(artifact_dir=tmp_path))
        if generation == "separate_app"
        else first_client
    )
    first_entered, release_first, second_attempted = Event(), Event(), Event()
    second_entered = Event()
    timeout = 10

    class ObservedLock:
        """Instrument acquisition only; exclusion is a real threading.Lock."""

        def __init__(self):
            self.lock = Lock()
            self.attempts = 0
            self.owner = None

        def __enter__(self):
            self.attempts += 1
            if self.attempts == 2:
                second_attempted.set()
            assert self.lock.acquire(timeout=timeout), "Inference lock leaked"
            self.owner = get_ident()
            return self

        def __exit__(self, *args):
            self.owner = None
            self.lock.release()

    gate = ObservedLock()
    monkeypatch.setattr(main, "INFERENCE_LOCK", gate)
    original_limits = ml.model_service.threadpool_limits
    original_predict = InferenceFixture.predict_proba
    sections, probabilities, responses, errors = [], [], {}, []

    def native_blas():
        return {
            pool["filepath"]: pool["num_threads"]
            for pool in threadpool_info()
            if pool["user_api"] == "blas"
        }

    @contextmanager
    def observed_limits(*args, **kwargs):
        # Keep the real ModelService context, including its native restoration.
        assert gate.owner == get_ident()
        before = {pool["filepath"]: pool["num_threads"] for pool in threadpool_info()}
        sections.append("enter")
        try:
            with original_limits(*args, **kwargs):
                assert set(native_blas().values()) == {1}
                yield
        finally:
            assert {
                pool["filepath"]: pool["num_threads"] for pool in threadpool_info()
            } == before
            assert (
                gate.owner == get_ident()
            ), "Inference lock released before native restoration"
            sections.append("exit")

    def predict_proba(self, frame):
        probabilities.append(self.probability)
        if len(probabilities) == 1:
            first_entered.set()
            assert release_first.wait(timeout), "First request release deadline"
            if fail_first:
                raise RuntimeError("Controlled inference failure")
        else:
            second_entered.set()
        return original_predict(self, frame)

    def forbidden(*args, **kwargs):
        pytest.fail("Inference must not train, refit, publish or query storage")

    monkeypatch.setattr(ml.model_service, "threadpool_limits", observed_limits)
    monkeypatch.setattr(InferenceFixture, "predict_proba", predict_proba)
    monkeypatch.setattr(ml.train, "train", forbidden)
    monkeypatch.setattr(Pipeline, "fit", forbidden)
    monkeypatch.setattr(ml.artifacts, "publish", forbidden)
    monkeypatch.setattr(main, "read_recent", forbidden)

    def fingerprint():
        return {
            str(path.relative_to(tmp_path)): (
                path.read_bytes(),
                path.stat().st_mtime_ns,
            )
            for path in tmp_path.rglob("*")
            if path.is_file()
        }

    def request(name, client):
        try:
            responses[name] = client.post("/predict", json=FEATURE_ROW)
        except BaseException as exc:
            errors.append(exc)

    # Change real BLAS settings in this test process so restoration to 2 is
    # distinguishable from the inference limit of 1; outer context restores host.
    with threadpool_limits(limits=2, user_api="blas"):
        before_native = native_blas()
        assert before_native, "Native BLAS required for this regression"
        assert set(before_native.values()) == {2}
        before_files = fingerprint()
        first = Thread(target=request, args=("first", first_client), daemon=True)
        second = Thread(target=request, args=("second", second_client), daemon=True)
        first.start()
        try:
            assert first_entered.wait(timeout)
            assert fingerprint() == before_files
            if generation != "same":
                # Explicit test-only publication while old-generation inference
                # is held; the second request must load the newly active bundle.
                activate(tmp_path, 0.1, "fixture-v2")
            expected_files = fingerprint()
            second.start()
            assert second_attempted.wait(timeout)
            assert not second_entered.is_set()
            assert sections == ["enter"]
            assert set(native_blas().values()) == {1}
        finally:
            release_first.set()
            first.join(timeout)
            if second.ident is not None:
                second.join(timeout)
        assert not first.is_alive() and not second.is_alive()
        assert not errors, errors
        assert sections == ["enter", "exit", "enter", "exit"]
        assert gate.attempts == 2
        assert second_entered.is_set()
        assert native_blas() == before_native
        assert fingerprint() == expected_files
        assert responses["first"].status_code == (503 if fail_first else 200)
        if fail_first:
            assert responses["first"].json() == {
                "detail": "Model inference unavailable"
            }
        else:
            assert responses["first"].json() == {
                "prediction": 1,
                "churn_probability": 0.7,
                "risk_level": "High",
            }
        expected_probability = 0.7 if generation == "same" else 0.1
        assert probabilities == [0.7, expected_probability]
        assert responses["second"].status_code == 200
        assert responses["second"].json() == {
            "prediction": int(expected_probability >= 0.6),
            "churn_probability": expected_probability,
            "risk_level": "High" if generation == "same" else "Low",
        }
