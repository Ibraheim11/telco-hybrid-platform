import pytest

from scripts import verify_gold


def test_gold_memory_gate_never_launches_below_threshold(monkeypatch, tmp_path):
    monkeypatch.setattr(verify_gold, "memory_gate", lambda full: {"allowed": False})
    monkeypatch.setattr(
        verify_gold.subprocess,
        "Popen",
        lambda *a, **k: pytest.fail("dbt must not start below the gate"),
    )
    with pytest.raises(RuntimeError, match="NOT RUN"):
        verify_gold.run_dbt("blocked", ["build"], tmp_path)
    assert (tmp_path / "blocked-gate.json").exists()
