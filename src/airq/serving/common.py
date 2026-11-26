"""Спільне для обох сервісів: метрики Prometheus, журнал запитів у PostgreSQL, фонове завантаження.

Журнал запитів (схема monitoring) і є поточним вікном, яке читає задача моніторингу дрейфу.
"""

from __future__ import annotations

import logging
import os
import threading
import time
from collections.abc import Callable

from fastapi import FastAPI, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

log = logging.getLogger("airq.serving")

REQUESTS = Counter(
    "airq_requests_total", "Запити до сервісу", ["service", "endpoint", "method", "status"]
)
LATENCY = Histogram(
    "airq_request_latency_seconds",
    "Час обробки запиту",
    ["service", "endpoint"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.2, 0.3, 0.5, 1, 2, 5, 10),
)
# службові ендпоінти не рахуємо, інакше проби і scrape заглушать реальний трафік
SKIP_PATHS = {"/metrics", "/health", "/livez"}

SCHEMA_SQL = """
CREATE SCHEMA IF NOT EXISTS monitoring;
CREATE TABLE IF NOT EXISTS monitoring.predictions (
    request_id uuid PRIMARY KEY,
    ts timestamptz NOT NULL DEFAULT now(),
    station text NOT NULL,
    feature_date date NOT NULL,
    features jsonb NOT NULL,
    prediction double precision NOT NULL,
    model_name text NOT NULL,
    model_version text NOT NULL,
    latency_ms double precision,
    source text
);
CREATE INDEX IF NOT EXISTS predictions_ts_idx ON monitoring.predictions (ts);
CREATE TABLE IF NOT EXISTS monitoring.labels (
    request_id uuid PRIMARY KEY REFERENCES monitoring.predictions (request_id),
    actual double precision NOT NULL,
    ts timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS monitoring.llm_requests (
    request_id uuid PRIMARY KEY,
    ts timestamptz NOT NULL DEFAULT now(),
    question text NOT NULL,
    answer text NOT NULL,
    top_k int NOT NULL,
    doc_ids text[],
    model text NOT NULL,
    prompt_sha256 text NOT NULL,
    index_version text NOT NULL,
    latency_s double precision,
    tokens_in int,
    tokens_out int
);
CREATE INDEX IF NOT EXISTS llm_requests_ts_idx ON monitoring.llm_requests (ts);
"""


def engine() -> Engine:
    return create_engine(os.environ["AIRQ_WAREHOUSE_URL"], pool_pre_ping=True)


def ensure_schema(eng: Engine) -> None:
    with eng.begin() as con:
        # два сервіси можуть стартувати одночасно; блокування робить DDL послідовним
        con.execute(text("SELECT pg_advisory_xact_lock(4242)"))
        for stmt in filter(str.strip, SCHEMA_SQL.split(";")):
            con.execute(text(stmt))


def instrument(app: FastAPI, service: str) -> None:
    """Лічильник і гістограма затримки для кожного запиту плюс ендпоінт /metrics."""

    @app.middleware("http")
    async def _metrics(request: Request, call_next):
        path = request.url.path
        if path in SKIP_PATHS:
            return await call_next(request)
        t0 = time.perf_counter()
        status = 500
        try:
            response = await call_next(request)
            status = response.status_code
            return response
        finally:
            # маршрут з шаблону, щоб не плодити ряди на кожен URL
            route = request.scope.get("route")
            endpoint = getattr(route, "path", "other")
            LATENCY.labels(service, endpoint).observe(time.perf_counter() - t0)
            REQUESTS.labels(service, endpoint, request.method, str(status)).inc()

    @app.get("/metrics", include_in_schema=False)
    def metrics() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


class Loader:
    """Завантажує модель у фоновому потоці і повторює спроби, поки не вийде.

    Поки завантаження не завершилось, /health віддає 503, тож Kubernetes не шле трафік
    у под, але й не перезапускає його (liveness дивиться на /livez).
    """

    def __init__(self, name: str, load: Callable[[], dict], retry_s: float = 10.0):
        self.name, self._load, self.retry_s = name, load, retry_s
        self.state: dict | None = None
        self.error: str | None = None
        self._stop = threading.Event()

    def start(self) -> None:
        threading.Thread(target=self._run, name=f"load-{self.name}", daemon=True).start()

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                self.state = self._load()
                self.error = None
                log.info("%s: завантажено %s", self.name, self.state.get("summary", ""))
                return
            except Exception as e:  # noqa: BLE001 - будь-яка помилка означає "ще не готовий"
                self.error = f"{type(e).__name__}: {e}"
                log.warning("%s: не завантажено (%s), повтор за %ss", self.name, e, self.retry_s)
                self._stop.wait(self.retry_s)

    @property
    def ready(self) -> bool:
        return self.state is not None
