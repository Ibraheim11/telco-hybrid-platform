"""Small contract tests for restoration, source provenance and Compose safety."""

import hashlib
import json
import zipfile
from pathlib import Path

import pytest
import yaml

from app.config import FEATURES, DatabaseSettings
from scripts.restore_starter import restore, safe_member

ROOT = Path(__file__).resolve().parents[1]
MANIFEST = ROOT / "docs" / "source-manifest.json"


def test_settings_require_secrets_and_valid_port():
    with pytest.raises(ValueError, match="POSTGRES_PASSWORD"):
        DatabaseSettings.from_env({})
    with pytest.raises(ValueError, match="POSTGRES_PORT"):
        DatabaseSettings.from_env({"POSTGRES_PASSWORD": "test", "POSTGRES_PORT": "0"})
    settings = DatabaseSettings.from_env({"POSTGRES_PASSWORD": "test-secret"})
    assert settings.port == 5433
    assert "test-secret" not in repr(settings)
    assert len(FEATURES) == len(set(FEATURES)) == 12
    assert not {"customer_id", "snapshot_date", "churned"}.intersection(FEATURES)


@pytest.mark.parametrize(
    "name",
    [
        "../escape",
        "/absolute",
        "Telecom_Churn/../escape",
        "Telecom_Churn/C:/escape",
        "Telecom_Churn\\escape",
        "Telecom_Churn/CON.txt",
        "Telecom_Churn/file.",
    ],
)
def test_unsafe_archive_paths(name):
    with pytest.raises(ValueError):
        safe_member(name)


def test_restore_preflights_all_collisions(tmp_path):
    archive = tmp_path / "input.zip"
    content = {"Telecom_Churn/a.txt": b"a", "Telecom_Churn/b.txt": b"b"}
    with zipfile.ZipFile(archive, "w") as z:
        for name, data in content.items():
            z.writestr(name, data)
    manifest = {
        "archive": {"sha256": hashlib.sha256(archive.read_bytes()).hexdigest()},
        "members": {
            name: {"sha256": hashlib.sha256(data).hexdigest()}
            for name, data in content.items()
        },
    }
    root = tmp_path / "project"
    destination = root / "vendor/starter/Telecom_Churn"
    destination.mkdir(parents=True)
    (destination / "b.txt").write_bytes(b"preserve")
    with pytest.raises(FileExistsError):
        restore(root, archive, manifest)
    assert not (destination / "a.txt").exists()
    assert (destination / "b.txt").read_bytes() == b"preserve"
    (destination / "b.txt").write_bytes(b"b")
    assert restore(root, archive, manifest) == 1
    assert restore(root, archive, manifest) == 0


def test_compose_is_postgres_only_and_bounded():
    config = yaml.safe_load((ROOT / "docker-compose.yml").read_text())
    assert set(config["services"]) == {"postgres"}
    service = config["services"]["postgres"]
    assert service["mem_limit"] == "384m"
    assert service["memswap_limit"] == "384m"
    assert service["cpus"] == 0.5
    assert service["ports"][0].startswith("127.0.0.1:")
    assert service["volumes"][1].endswith(":ro")
    assert ":?" in service["environment"]["POSTGRES_PASSWORD"]


def test_required_directories():
    for relative in (
        "data/source",
        "data/bronze",
        "data/silver",
        "data/checkpoints",
        "spark",
        "dags",
        "dbt/telco/models/staging",
        "dbt/telco/models/marts",
        "infra",
        "scripts",
        "artifacts",
        "kafka_demo",
        "ml",
        "workers",
        "app",
        "ui",
        "tests",
        ".github/workflows",
    ):
        assert (ROOT / relative).is_dir(), relative


def test_local_sources_match_manifest():
    manifest = json.loads(MANIFEST.read_text())
    archive = ROOT / manifest["archive"]["name"]
    if not archive.exists():
        pytest.skip("Instructor inputs distributed separately; restore locally first")
    for item in (manifest["archive"], manifest["assignment"]):
        assert (
            hashlib.sha256((ROOT / item["name"]).read_bytes()).hexdigest()
            == item["sha256"]
        )
    for name, item in manifest["members"].items():
        original = ROOT / "vendor/starter" / name
        assert hashlib.sha256(original.read_bytes()).hexdigest() == item["sha256"]
        if "/data/source/" in name:
            source = ROOT / "data/source" / Path(name).name
            assert hashlib.sha256(source.read_bytes()).hexdigest() == item["sha256"]
