"""Local serving API. Start with uvicorn app.main:app --host 127.0.0.1."""

import os
from dataclasses import asdict
from pathlib import Path
from threading import Lock
from typing import Annotated

import psycopg
from fastapi import FastAPI, HTTPException, Query
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from psycopg.rows import dict_row

from app.config import ROOT, DatabaseSettings
from app.schemas import (
    HealthResponse,
    PredictionRequest,
    PredictionResponse,
    StoredPrediction,
)
from ml.artifacts import resolve
from ml.model_service import ModelService

# ModelService's native thread limits are process-wide, across apps/generations.
INFERENCE_LOCK = Lock()

RECENT_SQL = """
    SELECT customer_id, churn_probability, risk_level, model_version, updated_at
    FROM serving.predictions
    ORDER BY updated_at DESC, customer_id ASC
    LIMIT %s
"""


class ActiveModel:
    """Reuse a loaded pipeline; recheck integrity and reload atomic publications."""

    def __init__(self, directory):
        self.directory = directory
        self.lock = Lock()
        self.manifest = None
        self.service = None

    def get(self):
        with self.lock:
            _, manifest = resolve(self.directory)
            if manifest != self.manifest:
                service = ModelService(self.directory, candidate_manifest=manifest)
                self.service, self.manifest = service, manifest
            return self.service


def read_recent(limit):
    with psycopg.connect(
        **asdict(DatabaseSettings.from_env()),
        connect_timeout=3,
        options="-c default_transaction_read_only=on -c statement_timeout=3000 "
        "-c lock_timeout=1000",
        row_factory=dict_row,
    ) as connection:
        rows = connection.execute(RECENT_SQL, (limit,)).fetchall()
        return [StoredPrediction.model_validate(row) for row in rows]


def create_app(*, artifact_dir=None):
    application = FastAPI(title="Telco churn serving", version="7B")
    models = ActiveModel(
        Path(artifact_dir or os.environ.get("MODEL_ARTIFACT_DIR", ROOT / "artifacts"))
    )

    @application.exception_handler(RequestValidationError)
    async def invalid_request(request, exc):
        # Never echo inputs (including NaN/Infinity) or validator exception objects.
        return JSONResponse(
            status_code=422,
            content={
                "detail": [
                    {"loc": list(error["loc"]), "msg": error["msg"]}
                    for error in exc.errors()
                ]
            },
        )

    @application.get("/health", response_model=HealthResponse)
    def health():
        model, database = "ready", "ready"
        try:
            models.get()
        except Exception:
            model = "unavailable"
        try:
            # Check SELECT permission, table and expected columns, even when empty.
            read_recent(0)
        except Exception:
            database = "unavailable"
        ready = model == database == "ready"
        result = HealthResponse(
            status="ready" if ready else "unavailable", model=model, database=database
        )
        return JSONResponse(
            status_code=200 if ready else 503, content=result.model_dump()
        )

    @application.post("/predict", response_model=PredictionResponse)
    def predict(features: PredictionRequest):
        try:
            # get() releases the cache lock before taking the inference lock.
            service = models.get()
            with INFERENCE_LOCK:
                result = service.predict(features.model_dump())
            return PredictionResponse.model_validate(result)
        except Exception:
            raise HTTPException(503, "Model inference unavailable") from None

    @application.get("/predictions/recent", response_model=list[StoredPrediction])
    def recent(limit: Annotated[int, Query(ge=1, le=100)] = 20):
        try:
            return read_recent(limit)
        except Exception:
            raise HTTPException(503, "Prediction storage unavailable") from None

    return application


app = create_app()
