"""Навчання baseline (персистентність) і моделі-кандидата на поділі за часом.

Навчальна вибірка збирається із сирого архіву під DVC тим самим кодом transform і
ознак, що й у пайплайні, тому пара (версія даних, git commit) повністю визначає результат.

    uv run python -m airq.train                # обидва запуски в MLflow + реєстрація
    uv run python -m airq.train --no-register  # для перевірки відтворюваності
    uv run python -m airq.train --alias challenger  # нова версія без зміни champion (ЛР4)

Разом з моделлю логуються reference/train.csv.gz і reference/test.csv.gz: ознаки, ціль і
прогноз моделі. Перший файл є еталонним вікном для моніторингу дрейфу, другий потрібен
для порівняння кандидата з champion на тому самому відкладеному періоді (ЛР4).
"""

from __future__ import annotations

import argparse
import json
import os
import tempfile
from pathlib import Path

import mlflow
import mlflow.sklearn
import numpy as np
import pandas as pd
from mlflow.models import infer_signature
from mlflow.tracking import MlflowClient
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.metrics import mean_absolute_error, root_mean_squared_error

from airq.etl import read_raw, transform
from airq.features import (
    FEATURE_VERSION,
    MODEL_INPUT_COLUMNS,
    add_request_features,
    build_features,
)
from airq.lineage import ROOT, data_version, git_commit, git_is_dirty
from airq.schema import STATIONS

EXPERIMENT = "airq-pm25-next-day"
MODEL_NAME = "airq-pm25-next-day"
EXCEEDANCE = 75.0
SEED = 42

# Поділ за часом по дню видачі прогнозу D (ціль це D + 1).
SPLIT = {
    "train": ("2013-03-01", "2016-02-29"),
    "validation": ("2016-03-01", "2016-08-31"),
    "test": ("2016-09-01", "2017-02-27"),
}
MODEL_PARAMS = {
    "max_iter": 300,
    "learning_rate": 0.05,
    "max_leaf_nodes": 31,
    "min_samples_leaf": 40,
    "l2_regularization": 1.0,
    "random_state": SEED,
}
SKOPS_TRUSTED = [
    "functools.partial",
    "sklearn.ensemble._hist_gradient_boosting.predictor.TreePredictor",
    "sklearn.utils.validation.check_array",
]
X_COLUMNS = MODEL_INPUT_COLUMNS
REFERENCE_COLUMNS = ["station", "feature_date", *X_COLUMNS, "target", "prediction"]


def build_dataset(raw_dir) -> pd.DataFrame:
    feats = build_features(transform(read_raw(raw_dir)))
    feats = add_request_features(feats)
    # мітка: середнє PM2.5 наступної доби для тієї ж станції
    nxt = feats[["station", "feature_date", "pm25_mean"]].copy()
    nxt["feature_date"] = nxt["feature_date"] - pd.Timedelta(days=1)
    nxt = nxt.rename(columns={"pm25_mean": "target"})
    ds = feats.merge(nxt, on=["station", "feature_date"], how="left")
    ds["station_code"] = ds["station"].map({s: i for i, s in enumerate(STATIONS)})
    return ds.dropna(subset=["target"]).reset_index(drop=True)


def split(ds: pd.DataFrame) -> dict[str, pd.DataFrame]:
    parts = {}
    for name, (a, b) in SPLIT.items():
        m = (ds["feature_date"] >= a) & (ds["feature_date"] <= b)
        parts[name] = ds.loc[m].reset_index(drop=True)
    return parts


def persistence(df: pd.DataFrame, fallback: float) -> np.ndarray:
    """Baseline: завтра = сьогодні; якщо сьогодні пропуск, то вчора; інакше середнє train."""
    return df["pm25_mean"].fillna(df["pm25_lag1"]).fillna(fallback).to_numpy()


def metrics(y_true, y_pred, prefix: str) -> dict[str, float]:
    y_true, y_pred = np.asarray(y_true), np.asarray(y_pred)
    actual, warned = y_true > EXCEEDANCE, y_pred > EXCEEDANCE
    tp = int((actual & warned).sum())
    return {
        f"{prefix}_mae": float(mean_absolute_error(y_true, y_pred)),
        f"{prefix}_rmse": float(root_mean_squared_error(y_true, y_pred)),
        f"{prefix}_exceedance_recall": tp / max(int(actual.sum()), 1),
        f"{prefix}_exceedance_precision": tp / max(int(warned.sum()), 1),
    }


def lineage_tags() -> dict[str, str]:
    return {
        "data_version": data_version(),
        "git_commit": git_commit(),
        "git_dirty": str(git_is_dirty()).lower(),
        "feature_version": FEATURE_VERSION,
    }


def log_reference(model, parts: dict[str, pd.DataFrame]) -> None:
    """Еталонні вибірки для моніторингу: те, на чому модель навчалась, і відкладений test."""
    with tempfile.TemporaryDirectory() as d:
        for name in ("train", "test"):
            df = parts[name].assign(prediction=model.predict(parts[name][X_COLUMNS]))
            path = Path(d) / f"{name}.csv.gz"
            df[REFERENCE_COLUMNS].to_csv(path, index=False)
            mlflow.log_artifact(str(path), artifact_path="reference")


def run(
    register: bool = True,
    experiment: str = EXPERIMENT,
    extra_tags: dict | None = None,
    alias: str = "champion",
) -> dict:
    raw_dir = os.environ.get("AIRQ_RAW_DIR", ROOT / "data" / "raw")
    ds = build_dataset(raw_dir)
    parts = split(ds)
    train = parts["train"]
    fallback = float(train["pm25_mean"].mean())
    tags = {**lineage_tags(), **(extra_tags or {})}
    common_params = {
        "split_train": "..".join(SPLIT["train"]),
        "split_validation": "..".join(SPLIT["validation"]),
        "split_test": "..".join(SPLIT["test"]),
        "rows_train": len(train),
        "rows_validation": len(parts["validation"]),
        "rows_test": len(parts["test"]),
        "target": "next-day mean PM2.5",
    }
    mlflow.set_experiment(experiment)

    with mlflow.start_run(run_name="baseline-persistence") as r:
        mlflow.set_tags({**tags, "model_type": "baseline"})
        mlflow.log_params({**common_params, "rule": "tomorrow = today"})
        res_b = {}
        for name in ("validation", "test"):
            res_b |= metrics(parts[name]["target"], persistence(parts[name], fallback), name)
        mlflow.log_metrics(res_b)
        baseline_run = r.info.run_id

    with mlflow.start_run(run_name="hgb-regressor") as r:
        mlflow.set_tags({**tags, "model_type": "candidate", "baseline_run_id": baseline_run})
        mlflow.log_params({**common_params, **MODEL_PARAMS, "features": ",".join(X_COLUMNS)})
        model = HistGradientBoostingRegressor(
            categorical_features=[0], **MODEL_PARAMS
        )  # column 0 = station_code
        model.fit(train[X_COLUMNS], train["target"])
        res_m = metrics(train["target"], model.predict(train[X_COLUMNS]), "train")
        for name in ("validation", "test"):
            res_m |= metrics(parts[name]["target"], model.predict(parts[name][X_COLUMNS]), name)
        mlflow.log_metrics(res_m)
        info = mlflow.sklearn.log_model(
            model,
            name="model",
            signature=infer_signature(train[X_COLUMNS], model.predict(train[X_COLUMNS])),
            input_example=train[X_COLUMNS].head(3),
            # модель наша власна: дозволяємо типи, які skops позначає для HistGradientBoosting
            skops_trusted_types=SKOPS_TRUSTED,
        )
        log_reference(model, parts)
        model_run = r.info.run_id

    print(f"запуск baseline {baseline_run}: test MAE {res_b['test_mae']:.3f}")
    print(f"запуск моделі   {model_run}: test MAE {res_m['test_mae']:.3f}")

    if register:
        mv = mlflow.register_model(info.model_uri, MODEL_NAME)
        client = MlflowClient()
        for k, v in {**tags, "baseline_test_mae": f"{res_b['test_mae']:.4f}"}.items():
            client.set_model_version_tag(MODEL_NAME, mv.version, k, v)
        client.set_registered_model_alias(MODEL_NAME, alias, mv.version)
        print(f"зареєстровано {MODEL_NAME} v{mv.version} з аліасом '{alias}'")
    return {
        "baseline_run": baseline_run,
        "model_run": model_run,
        **{f"baseline_{k}": v for k, v in res_b.items()},
        **res_m,
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-register", action="store_true")
    ap.add_argument("--experiment", default=EXPERIMENT)
    ap.add_argument("--alias", default="champion", help="аліас для нової версії")
    ap.add_argument("--tag", action="append", default=[], help="додатковий тег запуску key=value")
    ap.add_argument("--output-json", help="записати id запусків і метрики в цей файл")
    a = ap.parse_args()
    extra = dict(t.split("=", 1) for t in a.tag)
    res = run(register=not a.no_register, experiment=a.experiment, extra_tags=extra, alias=a.alias)
    if a.output_json:
        Path(a.output_json).write_text(json.dumps(res, indent=2))


if __name__ == "__main__":
    main()
