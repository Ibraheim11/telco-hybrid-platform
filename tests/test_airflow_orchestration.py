"""Phase 5 tests use isolated files and never run data containers."""

import importlib
import json
import subprocess
import sys
from pathlib import Path
from unittest.mock import Mock

import pytest

ROOT = Path(__file__).resolve().parents[1]
pytestmark = pytest.mark.skipif(
    not sys.platform.startswith("linux"), reason="Airflow host requires Linux/WSL"
)


@pytest.fixture
def runner(monkeypatch, tmp_path):
    monkeypatch.syspath_prepend(str(ROOT / "dags"))
    monkeypatch.setenv("AIRFLOW_HOME", str(tmp_path))
    return importlib.import_module("telco_airflow.runner")


def test_batch_runs_supplied_dataset_then_dbt_and_gold_check(runner, monkeypatch):
    workload = Mock()
    monkeypatch.setattr(runner, "run_workload", workload)
    runner.batch_pipeline()
    assert [call.args for call in workload.call_args_list] == [
        ("batch", "batch", ("python", "-m", "spark.batch_etl", "--load")),
        ("dbt", "gold", ("dbt", "build", "--profiles-dir", ".")),
        ("dbt", "gold", ("dbt", "test", "--profiles-dir", ".")),
        ("ml", "ml", ("python", "-m", "ml.check_gold")),
    ]


def test_training_requires_gold_first(runner, monkeypatch):
    workload = Mock()
    monkeypatch.setattr(runner, "run_workload", workload)
    runner.ml_pipeline()
    assert [call.args for call in workload.call_args_list] == [
        ("ml", "ml", ("python", "-m", "ml.check_gold")),
        ("ml", "ml", ("python", "-m", "ml.train")),
    ]


@pytest.mark.parametrize(
    ("pipeline", "completed_steps"), [("batch_pipeline", 1), ("ml_pipeline", 0)]
)
def test_failure_stops_downstream_commands(
    runner, monkeypatch, pipeline, completed_steps
):
    workload = Mock(side_effect=[None] * completed_steps + [RuntimeError("failed")])
    monkeypatch.setattr(runner, "run_workload", workload)
    with pytest.raises(RuntimeError, match="failed"):
        getattr(runner, pipeline)()
    assert workload.call_count == completed_steps + 1


def test_lock_spans_whole_pipeline_and_releases(runner, monkeypatch):
    def launch(service, profile, args, *, timeout, lifecycle):
        with pytest.raises(RuntimeError, match="holds the lock"):
            runner.ml_pipeline()

    workload = Mock(side_effect=launch)
    monkeypatch.setattr(runner, "run_workload", workload)
    runner.batch_pipeline()
    assert workload.call_count == 4
    workload.reset_mock()
    workload.side_effect = None
    runner.ml_pipeline()
    assert workload.call_count == 2


@pytest.mark.parametrize(
    ("container", "memory", "health", "connections", "message"),
    [
        ("a" * 64, "9999999999", "healthy", "10", "leftover"),
        ("", "1", "healthy", "10", "2.5 GiB"),
        ("", "9999999999", "unhealthy", "10", "unhealthy"),
        ("", "9999999999", "healthy", "7", "8 free"),
    ],
)
def test_preflight_fails_closed(
    runner, monkeypatch, container, memory, health, connections, message
):
    monkeypatch.setenv("DOCKER_HOST", "unix:///fixture")
    monkeypatch.delenv("DOCKER_CONTEXT", raising=False)
    monkeypatch.setattr(runner, "available_memory", Mock())
    monkeypatch.setattr(runner, "engine_id", Mock(return_value="fixture-engine"))
    calls = Mock(side_effect=[container, memory, "postgres-id", health, connections])
    monkeypatch.setattr(runner, "command", calls)
    with pytest.raises(RuntimeError, match=message.replace(".", r"\.")):
        runner.ml_pipeline()
    assert all("run" not in call.args[0] for call in calls.call_args_list)


@pytest.mark.parametrize("failure", ["timeout", "cancel", "nonzero", "none"])
def test_detached_launch_and_cleanup_preserve_outcome(runner, monkeypatch, failure):
    lifecycle = runner.WorkloadLifecycle()
    container = "b" * 64
    monkeypatch.setattr(runner, "preflight", Mock(return_value="fixture-engine"))
    monkeypatch.setattr(runner, "workload_container", Mock(return_value=container))
    cleanup = Mock()
    monkeypatch.setattr(runner, "cleanup_workload", cleanup)

    def docker_command(argv, **kwargs):
        assert runner.lease_path().exists() or "run" not in argv
        if "--images" in argv:
            return "stub"
        if "run" in argv:
            assert argv[:9] == (
                "docker",
                "compose",
                "-f",
                "docker-compose.yml",
                "-f",
                "docker-compose.ml.yml",
                "--profile",
                "ml",
                "run",
            )
            assert argv[-4:] == ("--entrypoint", "sleep", "ml", "90")
            assert {"--detach", "--no-deps", "--label"} <= set(argv)
            assert "--rm" not in argv
            return container
        if "exec" in argv:
            assert argv == ("docker", "exec", container, "python", "-m", "ml.train")
            if failure == "timeout":
                raise subprocess.TimeoutExpired("docker", 60)
            if failure == "cancel":
                lifecycle.cancel()
            if failure == "nonzero":
                raise RuntimeError("docker exec exited 17")

    monkeypatch.setattr(runner, "command", docker_command)
    errors = {
        "timeout": subprocess.TimeoutExpired,
        "cancel": runner.WorkloadCancelled,
        "nonzero": RuntimeError,
    }
    args = ("ml", "ml", ("python", "-m", "ml.train"))
    if failure in errors:
        with pytest.raises(errors[failure]):
            runner.run_workload(*args, timeout=60, lifecycle=lifecycle)
    else:
        runner.run_workload(*args, timeout=60, lifecycle=lifecycle)
    cleanup.assert_called_once()
    assert not cleanup.call_args.kwargs
    assert not runner.lease_path().exists()


def test_uncertain_launch_retains_ownership_even_if_cleanup_succeeds(
    runner, monkeypatch
):
    monkeypatch.setattr(runner, "reconcile_launch", Mock())
    monkeypatch.setattr(runner, "preflight", Mock(return_value="fixture-engine"))
    monkeypatch.setattr(runner, "cleanup_workload", Mock())
    monkeypatch.setattr(
        runner,
        "command",
        Mock(
            side_effect=[
                "stub",
                "image-id",
                subprocess.TimeoutExpired("compose", 20),
            ]
        ),
    )
    with pytest.raises(subprocess.TimeoutExpired):
        runner.run_workload(
            "ml",
            "ml",
            ("python", "-m", "ml.train"),
            timeout=60,
            lifecycle=runner.WorkloadLifecycle(),
        )
    with pytest.raises(RuntimeError, match="Unresolved"):
        runner.ml_pipeline()
    assert runner.lease_path().is_file()
    runner.cleanup_workload.assert_not_called()
    runner.reconcile_launch.assert_called_once()
    assert runner.command.call_count == 3


def test_failed_cleanup_and_recovery_hold_admission(runner, monkeypatch):
    token = "a" * 32
    runner.write_lease("fixture-engine", token)
    cleanup = Mock(side_effect=RuntimeError("Docker unavailable"))
    monkeypatch.setattr(runner, "cleanup_workload", cleanup)
    with pytest.raises(RuntimeError, match="unavailable"):
        runner.recover_workload()
    with pytest.raises(RuntimeError, match="Unresolved"):
        runner.batch_pipeline()
    cleanup.side_effect = None
    runner.recover_workload()
    cleanup.assert_called_with("fixture-engine", token)
    assert not runner.lease_path().exists()


def test_cleanup_refuses_foreign_container(runner, monkeypatch):
    monkeypatch.setattr(runner, "engine_id", Mock(return_value="fixture-engine"))
    monkeypatch.setattr(runner, "workload_container", Mock(side_effect=["b" * 64, ""]))
    docker = Mock()
    monkeypatch.setattr(runner, "command", docker)
    with pytest.raises(RuntimeError, match="ownership"):
        runner.cleanup_workload("fixture-engine", "a" * 32)
    docker.assert_not_called()


def test_repeated_cancellation_and_requests_during_cleanup(runner):
    lifecycle = runner.WorkloadLifecycle()
    lifecycle.cleaning = True
    lifecycle.cancel()
    lifecycle.cleaning = False
    lifecycle.cancel()
    with pytest.raises(runner.WorkloadCancelled):
        lifecycle.check_cancelled()


def test_missing_local_image_prevents_implicit_build(runner, monkeypatch):
    monkeypatch.setattr(runner, "preflight", Mock())
    command = Mock(side_effect=["stub", RuntimeError("image absent")])
    monkeypatch.setattr(runner, "command", command)
    with pytest.raises(RuntimeError, match="Build the ml image"):
        runner.run_workload(
            "ml",
            "ml",
            ("python", "-m", "ml.train"),
            timeout=60,
            lifecycle=runner.WorkloadLifecycle(),
        )
    assert command.call_count == 2


def test_subprocess_has_no_shell_and_propagates_nonzero(runner, monkeypatch):
    def fail(argv, **kwargs):
        assert argv == ("docker", "compose", "version")
        assert kwargs["check"]
        assert not kwargs.get("shell")
        assert kwargs["cwd"] == ROOT
        raise subprocess.CalledProcessError(17, argv, stderr="fixture error")

    monkeypatch.setattr(runner.subprocess, "run", fail)
    with pytest.raises(RuntimeError, match="exited 17"):
        runner.command(("docker", "compose", "version"))


def test_dagbag_import_schedules_graph_and_retries(runner, monkeypatch, tmp_path):
    pytest.importorskip("airflow")
    monkeypatch.setenv("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
    monkeypatch.setenv(
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", f"sqlite:///{tmp_path}/metadata.db"
    )
    # DagBag imports the real DAGs without starting a scheduler or task process.
    from airflow.dag_processing.dagbag import DagBag

    bag = DagBag(dag_folder=str(ROOT / "dags"), include_examples=False)
    assert not bag.import_errors
    assert set(bag.dags) == {"telco_batch_pipeline", "telco_ml_training_pipeline"}
    batch = bag.dags["telco_batch_pipeline"]
    ml = bag.dags["telco_ml_training_pipeline"]
    assert batch.timetable.can_be_scheduled
    assert batch.schedule == "@daily"
    assert not ml.timetable.can_be_scheduled
    assert ml.schedule is None
    for dag, task_id, function in [
        (batch, "load_and_validate_gold", runner.batch_pipeline),
        (ml, "validate_gold_and_train", runner.ml_pipeline),
    ]:
        assert dag.catchup is False
        assert dag.is_paused_upon_creation is True
        assert dag.max_active_runs == dag.max_active_tasks == 1
        assert dag.task_ids == [task_id]
        task = dag.get_task(task_id)
        assert task.python_callable is function
        assert task.retries == 0
        assert task.execution_timeout < dag.dagrun_timeout
        assert not task.downstream_task_ids


def test_airflow_host_config_keeps_global_concurrency_one(tmp_path):
    env_file = ROOT / "scripts" / "airflow_env.sh"
    result = subprocess.run(
        [
            "bash",
            "-c",
            'source "$1" && printf "%s|%s|%s" "$AIRFLOW__CORE__EXECUTOR" '
            '"$AIRFLOW__CORE__PARALLELISM" "$AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"',
            "test",
            str(env_file),
        ],
        env={
            "PATH": f"{Path(sys.executable).parent}:/usr/bin:/bin",
            "AIRFLOW_METADATA_PASSWORD": "fixture#/?",
            "AIRFLOW__API_AUTH__JWT_SECRET": "fixture",
            "AIRFLOW_METADATA_PORT": "15434",
        },
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=True,
    )
    assert result.stdout == (
        "LocalExecutor|1|postgresql+psycopg2://"
        "airflow:fixture%23%2F%3F@127.0.0.1:15434/airflow"
    )


@pytest.mark.parametrize("value,expected", [("1", 1), ("60", 60), ("300", 300)])
def test_launch_timeout_bounds(runner, monkeypatch, value, expected):
    monkeypatch.setenv("TELCO_DOCKER_LAUNCH_TIMEOUT_SECONDS", value)
    assert runner.launch_timeout() == expected


@pytest.mark.parametrize("value", ["0", "301", "-1", "1.5", "", "true", " 60"])
def test_invalid_launch_timeout(runner, monkeypatch, value):
    monkeypatch.setenv("TELCO_DOCKER_LAUNCH_TIMEOUT_SECONDS", value)
    with pytest.raises(ValueError):
        runner.launch_timeout()


@pytest.mark.parametrize(
    "state",
    ["created", "running", None, "wrong-token", "wrong-engine", "wrong-project"],
)
def test_timeout_reconciliation_never_mutates(runner, monkeypatch, caplog, state):
    token = "a" * 32
    cid = "b" * 64
    runner.write_lease("engine", token)
    original = runner.lease_path().read_bytes()
    monkeypatch.setattr(runner.time, "sleep", Mock())
    calls = []

    def query(args, **kwargs):
        calls.append(args)
        assert 0 < kwargs["timeout"] <= 2
        if args[:2] == ("docker", "info"):
            return "other" if state == "wrong-engine" else "engine"
        if "config" in args:
            return json.dumps({"name": "fixture-project"})
        if args[:2] == ("docker", "ps"):
            return cid if state is not None else ""
        if args[:2] == ("docker", "inspect"):
            return json.dumps(
                {
                    "Id": cid,
                    "Name": "/" + runner.WORKLOAD_CONTAINER,
                    "Config": {
                        "Labels": {
                            runner.WORKLOAD_LABEL: (
                                "foreign" if state == "wrong-token" else token
                            ),
                            "com.docker.compose.project": (
                                "foreign"
                                if state == "wrong-project"
                                else "fixture-project"
                            ),
                        }
                    },
                    "State": {"Status": state},
                }
            )
        pytest.fail(str(args))

    monkeypatch.setattr(runner, "command", query)
    found = runner.reconcile_launch("engine", token, runner.time.monotonic() + 30)
    assert found == (cid if state in ("created", "running") else None)
    assert runner.lease_path().read_bytes() == original
    assert all("exec" not in a and "run" not in a and "rm" not in a for a in calls)
    with pytest.raises(RuntimeError, match="Unresolved"):
        runner.ml_pipeline()


def test_late_creation_is_observed_without_retry(runner, monkeypatch):
    token = "a" * 32
    cid = "b" * 64
    clock = [0.0]
    monkeypatch.setattr(runner.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        runner.time, "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds)
    )
    queries = Mock(
        side_effect=[
            "engine",
            json.dumps({"name": "fixture"}),
            "",
            cid,
            json.dumps(
                {
                    "Id": cid,
                    "Name": "/" + runner.WORKLOAD_CONTAINER,
                    "Config": {
                        "Labels": {
                            runner.WORKLOAD_LABEL: token,
                            "com.docker.compose.project": "fixture",
                        }
                    },
                    "State": {"Status": "created"},
                }
            ),
        ]
    )
    monkeypatch.setattr(runner, "command", queries)
    assert runner.reconcile_launch("engine", token, 5) == cid
    assert clock[0] == 1
    assert queries.call_count == 5


@pytest.mark.parametrize("exhausted", [False, True])
def test_launch_consumes_overall_budget(runner, monkeypatch, exhausted):
    clock = [0.0]
    cid = "b" * 64
    monkeypatch.setattr(runner.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(runner, "preflight", Mock(return_value="engine"))
    monkeypatch.setattr(runner, "workload_container", Mock(return_value=cid))
    cleanup = Mock()
    monkeypatch.setattr(runner, "cleanup_workload", cleanup)
    launches, executions = [], []

    def command(args, **kwargs):
        if "--images" in args:
            return "image"
        if "run" in args:
            launches.append(kwargs["timeout"])
            clock[0] = 90 if exhausted else 40
            return cid
        if "exec" in args:
            executions.append(kwargs["timeout"])

    monkeypatch.setattr(runner, "command", command)
    if exhausted:
        with pytest.raises(TimeoutError, match="deadline"):
            runner.run_workload(
                "ml",
                "ml",
                ("python", "-m", "ml.train"),
                timeout=90,
                lifecycle=runner.WorkloadLifecycle(),
            )
        assert runner.lease_path().exists()
        cleanup.assert_not_called()
        assert not executions
    else:
        runner.run_workload(
            "ml",
            "ml",
            ("python", "-m", "ml.train"),
            timeout=90,
            lifecycle=runner.WorkloadLifecycle(),
        )
        assert executions == [50]
        assert not runner.lease_path().exists()
    assert launches == [60]


def test_reconciliation_exhausted_budget_keeps_lease(runner, monkeypatch):
    runner.write_lease("engine", "a" * 32)
    query = Mock()
    monkeypatch.setattr(runner, "command", query)
    assert runner.reconcile_launch("engine", "a" * 32, 0) is None
    query.assert_not_called()
    assert runner.lease_path().exists()


@pytest.mark.parametrize("container_state", ["created", "running"])
def test_preexisting_container_blocks_launch(runner, monkeypatch, container_state):
    monkeypatch.setattr(runner, "engine_id", Mock(return_value="engine"))
    monkeypatch.setattr(runner, "workload_container", Mock(return_value="b" * 64))
    query = Mock()
    monkeypatch.setattr(runner, "command", query)
    with pytest.raises(RuntimeError, match="leftover"):
        runner.run_workload(
            "ml",
            "ml",
            ("python", "-m", "ml.train"),
            timeout=90,
            lifecycle=runner.WorkloadLifecycle(),
        )
    query.assert_not_called()
    assert not runner.lease_path().exists()
