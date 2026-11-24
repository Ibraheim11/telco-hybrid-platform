"""UI HTTP contracts and rendering, without production artifacts or services."""

import ast
import json
import socket
from pathlib import Path
from threading import Thread

import httpx
import pytest
import uvicorn
from streamlit.testing.v1 import AppTest
from test_api import FEATURE_ROW, activate

from app import main
from app.config import FEATURES
from scripts.validate_dataset import CATEGORIES
from ui.api_client import APIClient, DashboardError, api_url, payload, summarize

ROW = dict(
    customer_id=1,
    churn_probability=0.7,
    risk_level="High",
    model_version="fixture",
    updated_at="2026-01-01T00:00:00Z",
)
READY = dict(status="ready", model="ready", database="ready")
RESULT = dict(prediction=1, churn_probability=0.7, risk_level="High")


def client_for(data, status=200):
    return APIClient(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(status, content=json.dumps(data))
        )
    )


def test_contract_and_methods():
    from ui.api_client import CATEGORIES as domains

    assert {k: set(v) for k, v in domains.items()} == CATEGORIES
    assert tuple(payload(FEATURE_ROW)) == FEATURES
    calls = []

    def handler(request):
        calls.append((request.method, request.url.path))
        assert request.extensions["timeout"] == dict(connect=2, read=5, write=5, pool=5)
        if request.method == "POST":
            assert json.loads(request.content) == FEATURE_ROW
            return httpx.Response(200, json=RESULT)
        if request.url.path == "/health":
            return httpx.Response(200, json=READY)
        assert request.url.params["limit"] == "100"
        return httpx.Response(200, json=[ROW])

    client = APIClient(transport=httpx.MockTransport(handler))
    assert client.health() == READY
    assert client.recent() == [ROW]
    assert client.predict(FEATURE_ROW) == RESULT
    assert calls == [
        ("GET", "/health"),
        ("GET", "/predictions/recent"),
        ("POST", "/predict"),
    ]


def test_empty_and_aggregation():
    assert client_for([]).recent() == []
    assert summarize([]) == dict(
        count=0, mean_probability=None, risks=dict(Low=0, Medium=0, High=0)
    )
    summary = summarize([ROW, ROW, dict(ROW, risk_level="Low", churn_probability=0.1)])
    assert summary["risks"] == dict(Low=1, Medium=0, High=2)
    assert summary["mean_probability"] == pytest.approx(0.5)


@pytest.mark.parametrize(
    "status,match", [(422, "422"), (503, "503"), (500, "failed"), (302, "failed")]
)
def test_http_errors(status, match):
    with pytest.raises(DashboardError, match=match) as exc:
        client_for({"detail": "password=secret traceback"}, status).predict(FEATURE_ROW)
    assert "secret" not in str(exc.value)


@pytest.mark.parametrize(
    "error,match",
    [(httpx.ReadTimeout, "timed out"), (httpx.ConnectError, "unreachable")],
)
def test_network_errors(error, match):
    def fail(request):
        raise error("password=secret", request=request)

    with pytest.raises(DashboardError, match=match):
        APIClient(transport=httpx.MockTransport(fail)).recent()


@pytest.mark.parametrize(
    "data",
    [
        None,
        {},
        [None],
        [dict(ROW, updated_at="bad")],
        [dict(ROW, updated_at="2026-01-01")],
        [dict(ROW, churn_probability=True)],
        [dict(ROW, risk_level="Low")],
        [dict(ROW, customer_id=True)],
        [dict(ROW, model_version="")],
    ],
)
def test_invalid_recent(data):
    with pytest.raises(DashboardError, match="invalid response"):
        client_for(data).recent()


@pytest.mark.parametrize(
    "data", [None, {}, dict(RESULT, prediction=True), dict(RESULT, churn_probability=2)]
)
def test_invalid_prediction(data):
    with pytest.raises(DashboardError, match="invalid response"):
        client_for(data).predict(FEATURE_ROW)


def test_bad_json():
    client = APIClient(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(200, text="internal secret")
        )
    )
    with pytest.raises(DashboardError, match="invalid response"):
        client.recent()


def test_health():
    unavailable = dict(READY, status="unavailable", database="unavailable")
    assert client_for(unavailable, 503).health() == unavailable
    for data, status in [(READY, 503), (unavailable, 200), ({}, 200), (None, 503)]:
        with pytest.raises(DashboardError, match="readiness response is invalid"):
            client_for(data, status).health()


@pytest.mark.parametrize(
    "change",
    [
        dict(age=-1),
        dict(autopay=2),
        dict(age=1.5),
        dict(monthly_fee=float("nan")),
        dict(region="bad"),
        dict(customer_id=1),
    ],
)
def test_local_validation(change):
    with pytest.raises(DashboardError):
        payload({**FEATURE_ROW, **change})


def test_configuration(monkeypatch):
    monkeypatch.delenv("TELCO_API_BASE_URL", raising=False)
    assert api_url() == "http://127.0.0.1:8000"
    for url in (
        "bad",
        "http://user:secret@localhost",
        "http://localhost:bad",
        "http://localhost/path",
    ):
        monkeypatch.setenv("TELCO_API_BASE_URL", url)
        with pytest.raises(DashboardError):
            api_url()


def test_no_backend_imports():
    for path in Path("ui").glob("*.py"):
        tree = ast.parse(path.read_text())
        imports = [n.module for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)]
        imports += [
            a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names
        ]
        assert not any(
            name.split(".")[0]
            in {"app", "ml", "psycopg", "joblib", "workers", "scripts", "sklearn"}
            for name in imports
            if name
        )


def test_render_form_and_result(monkeypatch):
    calls = []
    monkeypatch.setattr(APIClient, "health", lambda self: READY)
    monkeypatch.setattr(APIClient, "recent", lambda self: [ROW])

    def predict(self, values):
        calls.append(payload(values))
        return RESULT

    monkeypatch.setattr(APIClient, "predict", predict)
    app = AppTest.from_file(Path("ui/streamlit_app.py").resolve()).run()
    assert not app.exception
    assert len(app.selectbox) + len(app.number_input) == 12
    next(b for b in app.button if b.label == "Predict churn").click().run()
    assert not app.exception
    assert len(calls) == 1 and set(calls[0]) == set(FEATURES)
    assert "High" in [m.value for m in app.metric]


def test_render_failures(monkeypatch):
    def fail(self):
        raise DashboardError("API unreachable. Check the local API service.")

    monkeypatch.setattr(APIClient, "health", fail)
    monkeypatch.setattr(APIClient, "recent", fail)
    app = AppTest.from_file(Path("ui/streamlit_app.py").resolve()).run()
    assert not app.exception and len(app.error) == 2


def test_real_http_fixture(tmp_path, monkeypatch):
    """Serialized fixture inference through real loopback HTTP; no fitting."""
    activate(tmp_path)
    monkeypatch.setattr(main, "read_recent", lambda limit: [])
    before = {
        p: (p.read_bytes(), p.stat().st_mtime_ns)
        for p in tmp_path.rglob("*")
        if p.is_file()
    }
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        server = uvicorn.Server(
            uvicorn.Config(main.create_app(artifact_dir=tmp_path), log_level="error")
        )
        thread = Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
        thread.start()
        try:
            # Request retries are bounded; no external services are required.
            from time import monotonic, sleep

            deadline = monotonic() + 10
            while not server.started and thread.is_alive() and monotonic() < deadline:
                sleep(0.02)
            assert server.started
            client = APIClient(f"http://127.0.0.1:{sock.getsockname()[1]}")
            monkeypatch.setenv("TELCO_API_BASE_URL", client.base_url)
            assert client.health() == READY
            assert client.recent() == []
            assert client.predict(FEATURE_ROW) == RESULT
            app = AppTest.from_file(Path("ui/streamlit_app.py").resolve()).run()
            assert not app.exception
            assert any("No stored predictions" in item.value for item in app.info)
            next(b for b in app.button if b.label == "Predict churn").click().run()
            assert not app.exception
            assert "High" in [m.value for m in app.metric]
            assert before == {
                p: (p.read_bytes(), p.stat().st_mtime_ns)
                for p in tmp_path.rglob("*")
                if p.is_file()
            }
        finally:
            server.should_exit = True
            thread.join(10)
            assert not thread.is_alive()


@pytest.mark.parametrize(
    "control", ["\n", "\r", "\t", "\x00", "\x1f", "\x7f", "\x85", "\x9f"]
)
def test_configuration_controls_rejected(monkeypatch, control):
    value = f"http://localhost{control}:8000"
    constructors = [lambda: APIClient(value)]
    # OS environment variables cannot contain NUL; test that case explicitly.
    if control != "\x00":
        monkeypatch.setenv("TELCO_API_BASE_URL", value)
        constructors.append(APIClient)
    for construct in constructors:
        with pytest.raises(DashboardError) as exc:
            construct()
        assert str(exc.value) == "Invalid API URL configuration."


@pytest.mark.parametrize(
    "value",
    [
        "ftp://localhost",
        "file:///tmp/private",
        "http://user:secret@localhost",
        "http://user%3Asecret@localhost",
        "http://localhost/path",
        "http://localhost?token=secret",
        "http://localhost#secret",
        "http://localhost?",
        "http://localhost#",
        "http://localhost:bad",
        "http://[::zz]",
        "http://localhost:65536",
        "http://localhost:0",
    ],
)
def test_unsafe_configuration_rejected(monkeypatch, value):
    monkeypatch.setenv("TELCO_API_BASE_URL", value)
    with pytest.raises(DashboardError) as exc:
        APIClient()
    assert str(exc.value) == "Invalid API URL configuration."


def test_httpx_malformed_url_rejected(monkeypatch):
    value = "http://[::zz]"
    with pytest.raises(httpx.InvalidURL):
        httpx.URL(value)
    monkeypatch.setenv("TELCO_API_BASE_URL", value)
    with pytest.raises(DashboardError, match="^Invalid API URL configuration.$"):
        api_url()


@pytest.mark.parametrize(
    "value",
    [
        "http://127.0.0.1:8000",
        "http://localhost:8001/",
        "https://localhost:8443",
        "http://[::1]:8000/",
    ],
)
def test_valid_configuration_http_calls(monkeypatch, value):
    monkeypatch.setenv("TELCO_API_BASE_URL", value)
    calls = []

    def handler(request):
        calls.append((request.method, request.url.path))
        if request.url.path == "/health":
            return httpx.Response(200, json=READY)
        if request.url.path == "/predict":
            assert json.loads(request.content) == FEATURE_ROW
            return httpx.Response(200, json=RESULT)
        return httpx.Response(200, json=[ROW])

    client = APIClient(transport=httpx.MockTransport(handler))
    assert client.health() == READY
    assert client.recent() == [ROW]
    assert client.predict(FEATURE_ROW) == RESULT
    assert calls == [
        ("GET", "/health"),
        ("GET", "/predictions/recent"),
        ("POST", "/predict"),
    ]


@pytest.mark.parametrize("operation", ["health", "recent", "predict"])
def test_httpx_invalid_url_sanitized(monkeypatch, operation):
    client = APIClient()

    def fail(*args, **kwargs):
        raise httpx.InvalidURL("internal URL with secret")

    monkeypatch.setattr(httpx, "Client", fail)
    with pytest.raises(DashboardError) as exc:
        getattr(client, operation)(*([FEATURE_ROW] if operation == "predict" else []))
    assert str(exc.value) == "Invalid API URL configuration."


@pytest.mark.parametrize("value", ["http://localhost\n:8000", "http://[::zz]"])
def test_invalid_configuration_app_does_not_crash(monkeypatch, value):
    monkeypatch.setenv("TELCO_API_BASE_URL", value)

    def forbidden(*args, **kwargs):
        pytest.fail("Invalid configuration must not send HTTP requests")

    monkeypatch.setattr(httpx.Client, "request", forbidden)
    app = AppTest.from_file(Path("ui/streamlit_app.py").resolve()).run()
    assert not app.exception
    assert [error.value for error in app.error] == ["Invalid API URL configuration."]
    assert not app.metric


def test_duplicate_customer_response_rejected():
    with pytest.raises(DashboardError) as exc:
        client_for([ROW, dict(ROW, churn_probability=0.1, risk_level="Low")]).recent()
    assert str(exc.value) == "API returned an invalid response."
    rows = [ROW, dict(ROW, customer_id=2)]
    parsed = client_for(rows).recent()
    assert parsed == rows
    assert summarize(parsed)["count"] == 2


def test_duplicate_response_never_reaches_metrics(monkeypatch):
    monkeypatch.setattr(APIClient, "health", lambda self: READY)
    recent = APIClient.recent
    monkeypatch.setattr(
        APIClient, "recent", lambda self: recent(client_for([ROW, ROW]))
    )

    def forbidden(*args, **kwargs):
        pytest.fail("Duplicate rows must not reach summary calculations")

    # AppTest executes the script as __main__, importing this patched helper.
    monkeypatch.setattr("ui.api_client.summarize", forbidden)
    app = AppTest.from_file(Path("ui/streamlit_app.py").resolve()).run()
    assert not app.exception
    assert [error.value for error in app.error] == ["API returned an invalid response."]
    assert not app.metric
