"""Shared contracts and explicit settings; no connections or import-time I/O."""

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Mapping

ROOT = Path(
    os.environ.get("PROJECT_DIR", Path(__file__).resolve().parents[1])
).resolve()
MODEL_PATH = ROOT / "artifacts" / "churn_model.joblib"
METRICS_PATH = ROOT / "artifacts" / "metrics.json"
CATEGORICAL = ("region", "plan_type", "contract_type")
NUMERIC = (
    "age",
    "tenure_months",
    "monthly_fee",
    "autopay",
    "avg_daily_minutes",
    "avg_daily_data_gb",
    "support_calls_30d",
    "late_payments_30d",
    "days_since_last_activity",
)
FEATURES = CATEGORICAL + NUMERIC


@dataclass(frozen=True)
class DatabaseSettings:
    host: str
    port: int
    dbname: str
    user: str
    password: str = field(repr=False)

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "DatabaseSettings":
        values = os.environ if env is None else env
        password = values.get("POSTGRES_PASSWORD", "")
        if not password or password == "replace-with-a-local-password":
            raise ValueError("Set a non-placeholder POSTGRES_PASSWORD")
        port = int(values.get("POSTGRES_PORT", "5433"))
        if not 1 <= port <= 65535:
            raise ValueError("POSTGRES_PORT must be between 1 and 65535")
        return cls(
            host=values.get("POSTGRES_HOST", "localhost"),
            port=port,
            dbname=values.get("POSTGRES_DB", "telco"),
            user=values.get("POSTGRES_USER", "telco"),
            password=password,
        )
