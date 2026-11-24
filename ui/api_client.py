"""HTTP-only dashboard boundary; no backend imports or import-time I/O."""

import os
from collections import Counter
from datetime import datetime
from math import isfinite
from urllib.parse import urlsplit

import httpx

RISKS = ("Low", "Medium", "High")
# Domains from scripts/validate_dataset.py and infra/init.sql, checked in tests.
CATEGORIES = {
    "region": ("Cairo", "Alex", "Delta", "UpperEgypt"),
    "plan_type": ("Basic", "Plus", "Premium"),
    "contract_type": ("Monthly", "Annual"),
}
INTEGERS = (
    "age",
    "tenure_months",
    "autopay",
    "support_calls_30d",
    "late_payments_30d",
    "days_since_last_activity",
)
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
FEATURES = (*CATEGORIES, *NUMERIC)


class DashboardError(Exception):
    """Only fixed, safe messages may cross into the interface."""


def api_url():
    return validate_api_url(
        os.environ.get("TELCO_API_BASE_URL", "http://127.0.0.1:8000")
    )


def validate_api_url(value):
    try:
        # urlsplit strips some controls; reject them before either parser runs.
        if any(ord(char) <= 32 or 127 <= ord(char) <= 159 for char in value):
            raise ValueError
        url = httpx.URL(value)
        parts = urlsplit(value)
        if (
            url.scheme not in ("http", "https")
            or not url.host
            or not parts.hostname
            or parts.username is not None
            or parts.password is not None
            or "?" in value
            or "#" in value
            or parts.path not in ("", "/")
            or parts.port == 0
        ):
            raise ValueError
    except (ValueError, httpx.InvalidURL):
        raise DashboardError("Invalid API URL configuration.") from None
    return str(url).rstrip("/")


def payload(values):
    if set(values) != set(FEATURES):
        raise DashboardError("Enter exactly the twelve model features.")
    for key, options in CATEGORIES.items():
        if values[key] not in options:
            raise DashboardError("Choose a listed category.")
    for key in NUMERIC:
        v = values[key]
        if (
            type(v) not in (int, float)
            or not isfinite(v)
            or v < 0
            or (key in INTEGERS and v != int(v))
            or (key == "autopay" and v not in (0, 1))
        ):
            raise DashboardError("Use finite nonnegative numbers and whole counts.")
    return {key: values[key] for key in FEATURES}


def probability(row):
    v = row["churn_probability"]
    if type(v) not in (int, float) or not isfinite(v) or not 0 <= v <= 1:
        raise ValueError
    risk = row["risk_level"]
    if risk not in RISKS or risk != (
        "Low" if v < 0.3 else "Medium" if v < 0.7 else "High"
    ):
        raise ValueError


def parse_prediction(data):
    if not isinstance(data, dict):
        raise ValueError
    probability(data)
    if type(data["prediction"]) is not int or data["prediction"] not in (0, 1):
        raise ValueError
    return {key: data[key] for key in ("prediction", "churn_probability", "risk_level")}


def parse_recent(data):
    if not isinstance(data, list) or len(data) > 100:
        raise ValueError
    rows = []
    customer_ids = set()
    for row in data:
        probability(row)
        if type(row["customer_id"]) is not int or row["customer_id"] <= 0:
            raise ValueError
        if row["customer_id"] in customer_ids:
            raise ValueError
        customer_ids.add(row["customer_id"])
        if (
            not isinstance(row["model_version"], str)
            or not row["model_version"].strip()
        ):
            raise ValueError
        timestamp = datetime.fromisoformat(row["updated_at"].replace("Z", "+00:00"))
        if timestamp.tzinfo is None:
            raise ValueError
        rows.append(
            {
                key: row[key]
                for key in (
                    "customer_id",
                    "churn_probability",
                    "risk_level",
                    "model_version",
                    "updated_at",
                )
            }
        )
    return rows


def summarize(rows):
    counts = Counter(row["risk_level"] for row in rows)
    return {
        "count": len(rows),
        "mean_probability": (
            sum(row["churn_probability"] for row in rows) / len(rows) if rows else None
        ),
        "risks": {risk: counts[risk] for risk in RISKS},
    }


class APIClient:
    def __init__(self, base_url=None, *, transport=None):
        self.base_url = api_url() if base_url is None else validate_api_url(base_url)
        self.transport = transport

    def request(self, method, endpoint, *, body=None):
        try:
            with httpx.Client(
                base_url=self.base_url,
                timeout=httpx.Timeout(5, connect=2),
                transport=self.transport,
                trust_env=False,
                follow_redirects=False,
            ) as client:
                response = client.request(method, endpoint, json=body)
        except httpx.InvalidURL:
            raise DashboardError("Invalid API URL configuration.") from None
        except httpx.TimeoutException:
            raise DashboardError("API request timed out. Try again.") from None
        except httpx.RequestError:
            raise DashboardError(
                "API unreachable. Check the local API service."
            ) from None
        if response.status_code == 422:
            raise DashboardError(
                "API rejected the input (422). Review the form values."
            )
        if response.status_code == 503 and endpoint != "/health":
            raise DashboardError("API dependency unavailable (503). Try again later.")
        if response.status_code not in (200, 503) or (
            response.status_code == 503 and endpoint != "/health"
        ):
            raise DashboardError("API request failed. Check the local service.")
        try:
            return response.status_code, response.json()
        except ValueError:
            raise DashboardError("API returned an invalid response.") from None

    def parsed(self, method, endpoint, parser, *, body=None):
        _, data = self.request(method, endpoint, body=body)
        try:
            return parser(data)
        except (ValueError, KeyError, TypeError, AttributeError, OverflowError):
            raise DashboardError("API returned an invalid response.") from None

    def health(self):
        code, data = self.request("GET", "/health")
        try:
            if not isinstance(data, dict) or any(
                data[k] not in ("ready", "unavailable")
                for k in ("status", "model", "database")
            ):
                raise ValueError
            ready = data["model"] == data["database"] == "ready"
            if (data["status"] == "ready") != ready or (code == 200) != ready:
                raise ValueError
            return data
        except (KeyError, TypeError, ValueError):
            raise DashboardError(
                "API reachable, but readiness response is invalid."
            ) from None

    def recent(self):
        return self.parsed("GET", "/predictions/recent?limit=100", parse_recent)

    def predict(self, values):
        return self.parsed("POST", "/predict", parse_prediction, body=payload(values))
