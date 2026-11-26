"""Задача моніторингу: еталонне вікно (train моделі champion) проти поточного (журнал запитів).

Запускається за розкладом (CronJob), рахує звіт Evidently, публікує числа в Pushgateway,
логує звіт у MLflow (експеримент airq-monitoring) і записує вікно в monitoring.drift_windows.

    uv run --group monitor python -m airq.monitoring.drift
    uv run --group monitor python -m airq.monitoring.drift --window-minutes 60 --no-push
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import tempfile
import time
from datetime import UTC, datetime, timedelta
from functools import lru_cache
from pathlib import Path

import numpy as np
import pandas as pd
import yaml
from sqlalchemy import text

from airq.features import FEATURE_COLUMNS
from airq.lineage import ROOT
from airq.serving.common import engine, ensure_schema

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger("airq.drift")

CONFIG_PATH = Path(os.environ.get("AIRQ_MONITORING_CONFIG", ROOT / "configs" / "monitoring.yaml"))
EXPERIMENT = "airq-monitoring"

WINDOWS_SQL = """
CREATE TABLE IF NOT EXISTS monitoring.drift_windows (
    id bigserial PRIMARY KEY,
    window_start timestamptz NOT NULL,
    window_end timestamptz NOT NULL,
    rows int NOT NULL,
    labeled_rows int NOT NULL,
    model_version text,
    alert_score double precision,
    share_drifted double precision,
    mlflow_run_id text,
    created_at timestamptz NOT NULL DEFAULT now()
)
"""


@lru_cache
def load_config() -> dict:
    return yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8"))


def reference_frame(cfg: dict) -> tuple[pd.DataFrame, dict]:
    """reference/<train|test>.csv.gz з запуску, з якого зареєстровано поточний champion."""
    from mlflow.artifacts import download_artifacts
    from mlflow.tracking import MlflowClient

    client = MlflowClient()
    mv = client.get_model_version_by_alias(cfg["model"]["name"], cfg["model"]["alias"])
    d = tempfile.mkdtemp(prefix="airq-ref-")
    ref = pd.read_csv(
        download_artifacts(
            run_id=mv.run_id, artifact_path=f"reference/{cfg['reference']}.csv.gz", dst_path=d
        )
    )
    run = client.get_run(mv.run_id)
    meta = {
        "model_version": str(mv.version),
        "run_id": mv.run_id,
        "reference_test_mae": run.data.metrics.get("test_mae", float("nan")),
    }
    return ref, meta


def current_frame(eng, start: datetime, end: datetime) -> pd.DataFrame:
    q = text(
        "SELECT p.request_id, p.ts, p.station, p.feature_date, p.features, p.prediction, "
        "p.model_version, l.actual FROM monitoring.predictions p "
        "LEFT JOIN monitoring.labels l USING (request_id) "
        "WHERE p.ts > :s AND p.ts <= :e ORDER BY p.ts"
    )
    with eng.connect() as con:
        rows = pd.read_sql(q, con, params={"s": start, "e": end})
    if rows.empty:
        return rows
    feats = pd.json_normalize(
        rows["features"].map(lambda f: f if isinstance(f, dict) else json.loads(f))
    )
    for c in FEATURE_COLUMNS:  # ознака могла не прийти в запиті зовсім
        if c not in feats:
            feats[c] = np.nan
    return pd.concat([rows.drop(columns="features"), feats[FEATURE_COLUMNS].astype(float)], axis=1)


def run_report(ref: pd.DataFrame, cur: pd.DataFrame, cfg: dict):
    from evidently import DataDefinition, Dataset, Report
    from evidently.metrics import ValueDrift
    from evidently.presets import DataDriftPreset

    d = cfg["drift"]
    numeric = [*FEATURE_COLUMNS, "prediction"]
    cols = [*numeric, *d["categorical"]]
    definition = DataDefinition(numerical_columns=numeric, categorical_columns=d["categorical"])
    metrics = [
        DataDriftPreset(
            columns=[*FEATURE_COLUMNS, *d["categorical"]],
            num_method=d["num_method"],
            cat_method=d["cat_method"],
            threshold=d["stattest_threshold"],
            drift_share=d["drift_share"],
        ),
        *[
            ValueDrift(column=c, method=d["score_method"], threshold=_threshold(cfg, c))
            for c in numeric
        ],
        # дрейф прогнозу тим самим тестом, що й ознаки
        ValueDrift(column="prediction", method=d["num_method"], threshold=d["stattest_threshold"]),
    ]
    snap = Report(metrics).run(
        Dataset.from_pandas(cur[cols], data_definition=definition),
        Dataset.from_pandas(ref[cols], data_definition=definition),
    )
    return snap


def _threshold(cfg: dict, col: str) -> float:
    a = cfg["alert"]
    return a["threshold"] if col == a["feature"] else 0.1  # 0.1 це стандарт Evidently


def parse(snap, cfg: dict) -> dict:
    """Числа з результату Evidently: p-value тесту і рішення по кожній колонці, частка колонок
    з дрейфом, відстань Вассерштейна по кожній числовій колонці."""
    d = cfg["drift"]
    out = {"pvalue": {}, "detected": {}, "score": {}, "share": None, "count": None}
    for m in snap.dict()["metrics"]:
        c = m["config"]
        kind = c["type"].rsplit(":", 1)[-1]
        if kind == "DriftedColumnsCount":
            out["share"], out["count"] = m["value"]["share"], m["value"]["count"]
        elif kind == "ValueDrift":
            col, method, val = c["column"], c["method"], float(m["value"])
            if method == d["score_method"]:
                out["score"][col] = val
            else:
                out["pvalue"][col] = val
                out["detected"][col] = int(val < c["threshold"])
    return out


def push(res: dict, meta: dict, cfg: dict, n: int, n_lab: int, mae: dict | None, end: datetime):
    from prometheus_client import CollectorRegistry, Gauge, push_to_gateway

    reg = CollectorRegistry()

    def g(name, doc, labels=()):
        return Gauge(name, doc, labels, registry=reg)

    g("airq_drift_window_rows", "Запитів у поточному вікні").set(n)
    g("airq_drift_window_labeled_rows", "Запитів з фактом у вікні").set(n_lab)
    g("airq_drift_last_run_timestamp_seconds", "Коли задача відпрацювала").set(time.time())
    g("airq_drift_window_end_timestamp_seconds", "Кінець вікна").set(end.timestamp())
    g("airq_drift_model_version", "Версія champion, з якою порівнювали").set(
        float(meta["model_version"])
    )
    if res is not None:
        pv = g("airq_drift_feature_pvalue", "p-value тесту DataDriftPreset", ["feature"])
        dt = g("airq_drift_feature_detected", "1, якщо тест побачив дрейф", ["feature"])
        for f, v in res["pvalue"].items():
            pv.labels(f).set(v)
            dt.labels(f).set(res["detected"][f])
        sc = g("airq_drift_score", "Нормована відстань Вассерштейна", ["feature", "method"])
        for f, v in res["score"].items():
            sc.labels(f, cfg["drift"]["score_method"]).set(v)
        g("airq_drift_share_drifted_columns", "Частка колонок з дрейфом").set(res["share"])
        g("airq_drift_drifted_columns", "Кількість колонок з дрейфом").set(res["count"])
    a = cfg["alert"]
    g("airq_drift_alert_threshold", "Поріг сповіщення", ["feature"]).labels(a["feature"]).set(
        a["threshold"]
    )
    g("airq_reference_mae", "MAE моделі на test при навчанні").set(meta["reference_test_mae"])
    if mae is not None:
        g("airq_window_mae", "MAE моделі у вікні за запитами з фактом").set(mae["model"])
        g("airq_window_baseline_mae", "MAE baseline (завтра = сьогодні) у вікні").set(
            mae["baseline"]
        )
    url = os.environ.get("PUSHGATEWAY_URL", "localhost:9091")
    push_to_gateway(url, job="airq_drift", registry=reg)
    log.info("метрики відправлено в Pushgateway %s", url)


def log_mlflow(snap, res, meta, start, end, n, n_lab, mae, cfg) -> str:
    import mlflow

    mlflow.set_experiment(EXPERIMENT)
    with mlflow.start_run(run_name=f"window-{end:%Y%m%d-%H%M}") as r:
        mlflow.set_tags({"model_version": meta["model_version"], "reference_run": meta["run_id"]})
        mlflow.log_params(
            {
                "window_start": start.isoformat(),
                "window_end": end.isoformat(),
                "num_method": cfg["drift"]["num_method"],
                "alert_feature": cfg["alert"]["feature"],
                "alert_threshold": cfg["alert"]["threshold"],
            }
        )
        m = {"rows": n, "labeled_rows": n_lab, "share_drifted": res["share"]}
        m |= {f"score_{k}": v for k, v in res["score"].items()}
        m |= {f"pvalue_{k}": v for k, v in res["pvalue"].items()}
        if mae is not None:
            m["window_mae"], m["window_baseline_mae"] = mae["model"], mae["baseline"]
        mlflow.log_metrics(m)
        with tempfile.TemporaryDirectory() as d:
            snap.save_html(f"{d}/drift_report.html")
            snap.save_json(f"{d}/drift_report.json")
            mlflow.log_artifacts(d, artifact_path="evidently")
        return r.info.run_id


def main() -> None:
    cfg = load_config()
    ap = argparse.ArgumentParser()
    ap.add_argument("--window-minutes", type=int, default=cfg["window"]["minutes"])
    ap.add_argument("--no-push", action="store_true")
    ap.add_argument("--no-mlflow", action="store_true")
    ap.add_argument("--html", help="зберегти звіт Evidently ще й у цей файл")
    a = ap.parse_args()

    end = datetime.now(UTC)
    start = end - timedelta(minutes=a.window_minutes)
    eng = engine()
    ensure_schema(eng)
    with eng.begin() as con:
        con.execute(text(WINDOWS_SQL))
    ref, meta = reference_frame(cfg)
    cur = current_frame(eng, start, end)
    n = len(cur)
    n_lab = int(cur["actual"].notna().sum()) if n else 0
    log.info(
        "вікно %s .. %s: %d запитів, %d з фактом; champion v%s",
        f"{start:%H:%M:%S}",
        f"{end:%H:%M:%S}",
        n,
        n_lab,
        meta["model_version"],
    )

    res = snap = run_id = mae = None
    if n >= cfg["window"]["min_rows"]:
        snap = run_report(ref, cur, cfg)
        res = parse(snap, cfg)
        if n_lab:
            lab = cur.dropna(subset=["actual"])
            # baseline з ЛР2: завтра = сьогодні (якщо сьогодні пропуск, то вчора)
            persist = lab["pm25_mean"].fillna(lab["pm25_lag1"])
            ok = persist.notna()
            mae = {
                "model": float((lab["prediction"] - lab["actual"]).abs().mean()),
                "baseline": float((persist[ok] - lab["actual"][ok]).abs().mean()),
            }
        f = cfg["alert"]["feature"]
        log.info(
            "%s: відстань %.3f (поріг %.2f); частка колонок з дрейфом %.2f; MAE вікна %s",
            f,
            res["score"][f],
            cfg["alert"]["threshold"],
            res["share"],
            "—" if mae is None else f"{mae['model']:.2f} (baseline {mae['baseline']:.2f})",
        )
        if a.html:
            snap.save_html(a.html)
        if not a.no_mlflow:
            run_id = log_mlflow(snap, res, meta, start, end, n, n_lab, mae, cfg)
    else:
        log.info("замало рядків (< %d), дрейф не рахуємо", cfg["window"]["min_rows"])

    with eng.begin() as con:
        con.execute(
            text(
                "INSERT INTO monitoring.drift_windows (window_start, window_end, rows, "
                "labeled_rows, model_version, alert_score, share_drifted, mlflow_run_id) "
                "VALUES (:s, :e, :n, :nl, :mv, :sc, :sh, :r)"
            ),
            {
                "s": start,
                "e": end,
                "n": n,
                "nl": n_lab,
                "mv": meta["model_version"],
                "sc": None if res is None else res["score"][cfg["alert"]["feature"]],
                "sh": None if res is None else res["share"],
                "r": run_id,
            },
        )
    if not a.no_push:
        push(res, meta, cfg, n, n_lab, mae, end)


if __name__ == "__main__":
    main()
