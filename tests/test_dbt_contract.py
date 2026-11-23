from pathlib import Path

import yaml

from app.config import FEATURES

ROOT = Path(__file__).resolve().parents[1]


def test_gold_contract_matches_shared_model_inputs():
    schema = yaml.safe_load((ROOT / "dbt/telco/models/schema.yml").read_text())
    gold = next(m for m in schema["models"] if m["name"] == "customer_churn_features")
    names = [c["name"] for c in gold["columns"]]
    assert len(names) == len(set(names)) == 15
    assert set(names) == set(FEATURES) | {"customer_id", "snapshot_date", "churned"}
    assert gold["config"]["contract"]["enforced"]
    assert all({"type": "not_null"} in c["constraints"] for c in gold["columns"])


def test_historical_sources_exclude_live_data():
    sources = yaml.safe_load((ROOT / "dbt/telco/models/sources.yml").read_text())
    assert [(s["name"], s["schema"]) for s in sources["sources"]] == [("raw", "raw")]
    assert {t["name"] for t in sources["sources"][0]["tables"]} == {
        "customers",
        "daily_activity",
    }
    for path in (ROOT / "dbt/telco/models").rglob("*.sql"):
        assert "live_events" not in path.read_text()
