from types import SimpleNamespace

import pytest

from scripts import run_integration as runner


@pytest.mark.parametrize(
    "host,wsl,allowed",
    [
        (runner.HOST_MINIMUM, runner.WSL_MINIMUM, True),
        (runner.HOST_MINIMUM - 1, runner.WSL_MINIMUM, False),
        (runner.HOST_MINIMUM, runner.WSL_MINIMUM - 1024, False),
    ],
)
def test_full_memory_gate_boundaries(monkeypatch, host, wsl, allowed):
    monkeypatch.setattr(runner, "host_available", lambda: host)
    monkeypatch.setattr(
        runner,
        "command",
        lambda args: SimpleNamespace(
            returncode=0, stdout=f"MemAvailable: {wsl // 1024} kB\n"
        ),
    )
    gate = runner.memory_gate()
    assert gate["allowed"] is allowed
    assert gate["minimum_host_available_bytes"] == 1610612736
    assert gate["minimum_wsl_available_bytes"] == 2147483648


def test_unknown_wsl_memory_fails_closed(monkeypatch):
    monkeypatch.setattr(runner, "host_available", lambda: runner.HOST_MINIMUM)
    monkeypatch.setattr(
        runner, "command", lambda args: SimpleNamespace(returncode=1, stdout="")
    )
    assert not runner.memory_gate()["allowed"]


def test_failed_gate_never_launches_docker(monkeypatch, tmp_path):
    monkeypatch.setattr(runner, "memory_gate", lambda full: {"allowed": False})
    monkeypatch.setattr(
        runner.subprocess,
        "Popen",
        lambda *a, **k: pytest.fail("Container must not start below gate"),
    )
    assert not runner.run("blocked", [], tmp_path, full=True)
    assert (tmp_path / "blocked-gate.json").exists()


def test_monitor_failure_stops_only_owned_container(monkeypatch, tmp_path):
    monkeypatch.setattr(runner, "memory_gate", lambda full: {"allowed": True})
    calls = []

    def command(args):
        calls.append(args)
        output = "postgres-id" if "ps" in args else "healthy"
        return SimpleNamespace(returncode=0, stdout=output)

    monkeypatch.setattr(runner, "command", command)
    process = SimpleNamespace(poll=lambda: None, wait=lambda timeout: 143)
    monkeypatch.setattr(runner.subprocess, "Popen", lambda *a, **k: process)

    def unavailable():
        raise RuntimeError("memory probe failed")

    monkeypatch.setattr(runner, "host_available", unavailable)
    with pytest.raises(RuntimeError, match="memory probe failed"):
        runner.run("interrupted", [], tmp_path)
    stop = [args for args in calls if args[:2] == ["docker", "stop"]]
    assert len(stop) == 1 and stop[0][-1].startswith("telco-phase2-interrupted-")
    assert (tmp_path / "interrupted-metrics.json").exists()
    assert (tmp_path / "interrupted.log").exists()
