"""ML-сервіс: прогноз середньодобового PM2.5 на D+1 для станції.

Модель береться з реєстру MLflow за аліасом (models:/<name>@<alias>) під час старту пода,
а не з образу. Щоб перейти на нову версію, досить перенести аліас і перезапустити Deployment.

    uvicorn airq.serving.ml_app:app --port 8080
"""

from __future__ import annotations

import json
import logging
import os
import time
import uuid
from contextlib import asynccontextmanager
from datetime import UTC, date, datetime, timedelta

import pandas as pd
from fastapi import FastAPI, Header, HTTPException, Response
from prometheus_client import Gauge, Histogram
from pydantic import BaseModel, Field, create_model
from sqlalchemy import text

from airq.features import FEATURE_COLUMNS, MODEL_INPUT_COLUMNS, add_request_features
from airq.schema import STATIONS
from airq.serving.common import Loader, engine, ensure_schema, instrument

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger("airq.ml")

SERVICE = "ml-api"
MODEL_NAME = os.environ.get("MODEL_NAME", "airq-pm25-next-day")
MODEL_ALIAS = os.environ.get("MODEL_ALIAS", "champion")
EXCEEDANCE = 75.0
STATION_CODE = {s: i for i, s in enumerate(STATIONS)}

MODEL_INFO = Gauge("airq_model_info", "Завантажена версія моделі", ["model", "alias", "version"])
MODEL_LOADED = Gauge("airq_model_loaded", "1, якщо модель завантажена")
PREDICTION = Histogram(
    "airq_prediction_pm25",
    "Розподіл прогнозів PM2.5, мкг/м³",
    buckets=(10, 25, 35, 50, 75, 100, 150, 200, 300, 500),
)

# усі ознаки необов'язкові: HistGradientBoosting сам обробляє пропуски датчиків
Features = create_model("Features", **{c: (float | None, None) for c in FEATURE_COLUMNS})


class PredictRequest(BaseModel):
    station: str = Field(examples=["Dongsi"])
    feature_date: date = Field(description="доба D, за яку пораховано ознаки; прогноз на D+1")
    features: Features  # type: ignore[valid-type]


class PredictResponse(BaseModel):
    request_id: str
    station: str
    forecast_date: date
    pm25_forecast: float
    exceedance: bool
    model_name: str
    model_version: str
    data_version: str


class Feedback(BaseModel):
    request_id: str
    actual: float = Field(description="фактичне середнє PM2.5 доби D+1")


def load_model() -> dict:
    import mlflow.sklearn
    from mlflow.tracking import MlflowClient

    client = MlflowClient()
    mv = client.get_model_version_by_alias(MODEL_NAME, MODEL_ALIAS)
    # вантажимо конкретну версію, на яку зараз вказує аліас: /version тоді відповідає моделі
    model = mlflow.sklearn.load_model(f"models:/{MODEL_NAME}/{mv.version}")
    eng = engine()
    ensure_schema(eng)
    info = {
        "model_name": MODEL_NAME,
        "alias": MODEL_ALIAS,
        "model_version": str(mv.version),
        "run_id": mv.run_id,
        "data_version": mv.tags.get("data_version", "unknown"),
        "git_commit": mv.tags.get("git_commit", "unknown"),
        "loaded_at": datetime.now(UTC).isoformat(timespec="seconds"),
    }
    MODEL_INFO.labels(MODEL_NAME, MODEL_ALIAS, info["model_version"]).set(1)
    MODEL_LOADED.set(1)
    return {"model": model, "engine": eng, "info": info, "summary": f"v{mv.version}"}


loader = Loader("model", load_model)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    loader.start()
    yield


app = FastAPI(title="airq ml-api", version="lab4", lifespan=lifespan)
instrument(app, SERVICE)
MODEL_LOADED.set(0)


@app.get("/livez")
def livez() -> dict:
    return {"status": "alive"}


@app.get("/health")
def health(response: Response) -> dict:
    if not loader.ready:
        response.status_code = 503
        return {"status": "loading", "error": loader.error}
    return {"status": "ready", "model_version": loader.state["info"]["model_version"]}


@app.get("/version")
def version() -> dict:
    if not loader.ready:
        raise HTTPException(503, "модель ще не завантажена")
    return loader.state["info"]


def to_frame(req: PredictRequest) -> pd.DataFrame:
    if req.station not in STATION_CODE:
        raise HTTPException(422, f"невідома станція {req.station}")
    row = {"station_code": STATION_CODE[req.station], **req.features.model_dump()}
    df = pd.DataFrame([row]).assign(feature_date=pd.Timestamp(req.feature_date))
    df = add_request_features(df)
    return df[MODEL_INPUT_COLUMNS].astype(float)


@app.post("/predict", response_model=PredictResponse)
def predict(
    req: PredictRequest, x_request_source: str | None = Header(default=None)
) -> PredictResponse:
    if not loader.ready:
        raise HTTPException(503, "модель ще не завантажена")
    t0 = time.perf_counter()
    st = loader.state
    y = float(st["model"].predict(to_frame(req))[0])
    PREDICTION.observe(y)
    rid = str(uuid.uuid4())
    info = st["info"]
    # кожен обслужений запит пишемо в журнал; якщо запис не вдався, запит вважається невдалим,
    # інакше поточне вікно моніторингу мовчки втрачало б рядки
    with st["engine"].begin() as con:
        con.execute(
            text(
                "INSERT INTO monitoring.predictions (request_id, station, feature_date, features, "
                "prediction, model_name, model_version, latency_ms, source) VALUES "
                "(:id, :st, :d, CAST(:f AS jsonb), :y, :mn, :mv, :lat, :src)"
            ),
            {
                "id": rid,
                "st": req.station,
                "d": req.feature_date,
                "f": json.dumps(req.features.model_dump()),
                "y": y,
                "mn": info["model_name"],
                "mv": info["model_version"],
                "lat": (time.perf_counter() - t0) * 1000,
                "src": x_request_source,
            },
        )
    return PredictResponse(
        request_id=rid,
        station=req.station,
        forecast_date=req.feature_date + timedelta(days=1),
        pm25_forecast=round(y, 2),
        exceedance=y > EXCEEDANCE,
        model_name=info["model_name"],
        model_version=info["model_version"],
        data_version=info["data_version"],
    )


@app.post("/feedback")
def feedback(fb: Feedback) -> dict:
    """Фактичне значення приходить через добу; з ним задача моніторингу рахує MAE вікна."""
    if not loader.ready:
        raise HTTPException(503, "модель ще не завантажена")
    with loader.state["engine"].begin() as con:
        n = con.execute(
            text(
                "INSERT INTO monitoring.labels (request_id, actual) "
                "SELECT request_id, :a FROM monitoring.predictions WHERE request_id = :id "
                "ON CONFLICT (request_id) DO UPDATE SET actual = EXCLUDED.actual, ts = now()"
            ),
            {"id": fb.request_id, "a": fb.actual},
        ).rowcount
    if n == 0:
        raise HTTPException(404, "немає такого request_id")
    return {"status": "ok"}
