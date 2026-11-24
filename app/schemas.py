"""HTTP shapes backed by the shared inference feature validator."""

from typing import Literal

import pandas as pd
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

from app.config import FEATURES
from ml.data import validate_features


class PredictionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, allow_inf_nan=False)

    region: str
    plan_type: str
    contract_type: str
    age: int | float
    tenure_months: int | float
    monthly_fee: int | float
    autopay: int | float
    avg_daily_minutes: int | float
    avg_daily_data_gb: int | float
    support_calls_30d: int | float
    late_payments_30d: int | float
    days_since_last_activity: int | float

    @model_validator(mode="after")
    def check_features(self):
        # Keep categorical domains, numeric integrality and bounds in one place.
        try:
            validate_features(pd.DataFrame([self.model_dump()], columns=FEATURES))
        except OverflowError:
            raise ValueError("Numeric feature exceeds the inference range") from None
        return self


class PredictionResponse(BaseModel):
    prediction: Literal[0, 1]
    churn_probability: float = Field(ge=0, le=1, allow_inf_nan=False)
    risk_level: Literal["Low", "Medium", "High"]


class StoredPrediction(BaseModel):
    customer_id: int = Field(gt=0)
    churn_probability: float = Field(ge=0, le=1, allow_inf_nan=False)
    risk_level: Literal["Low", "Medium", "High"]
    model_version: str = Field(min_length=1)
    updated_at: AwareDatetime


class HealthResponse(BaseModel):
    status: Literal["ready", "unavailable"]
    model: Literal["ready", "unavailable"]
    database: Literal["ready", "unavailable"]
