"""Перенавчання за сповіщенням про дрейф (stretch ЛР4). Запускає його alert_hook як Job.

Навчальна вибірка: reference/train поточного champion плюс запити з вікна, яке спрацювало,
для яких уже є факт. Кандидат оцінюється на тому самому відкладеному test, що й champion
(reference/test), і реєструється з аліасом challenger. Аліас champion не чіпаємо: просування
затверджує людина (design.md 5.5), правило з 5.4 записується тегом promotion_rule.

    python -m airq.monitoring.retrain --window-id 12 --alert-fingerprint abc
"""

from __future__ import annotations

import argparse
import logging
import os
import tempfile

import mlflow
import mlflow.sklearn
import pandas as pd
from mlflow.artifacts import download_artifacts
from mlflow.models import infer_signature
from mlflow.tracking import MlflowClient
from sklearn.ensemble import HistGradientBoostingRegressor
from sqlalchemy import text

from airq.features import add_request_features
from airq.monitoring.drift import current_frame, load_config
from airq.schema import STATIONS
from airq.serving.common import engine
from airq.train import (
    EXPERIMENT,
    MODEL_PARAMS,
    REFERENCE_COLUMNS,
    SKOPS_TRUSTED,
    X_COLUMNS,
    metrics,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger("airq.retrain")


def window(eng, window_id: int | None):
    q = "SELECT id, window_start, window_end FROM monitoring.drift_windows "
    q += "WHERE id = :id" if window_id else "WHERE alert_score IS NOT NULL ORDER BY id DESC LIMIT 1"
    with eng.connect() as con:
        return con.execute(text(q), {"id": window_id}).mappings().one()


def window_rows(eng, w) -> pd.DataFrame:
    cur = current_frame(eng, w["window_start"], w["window_end"]).dropna(subset=["actual"])
    cur = cur.assign(
        feature_date=pd.to_datetime(cur["feature_date"]),
        station_code=cur["station"].map({s: i for i, s in enumerate(STATIONS)}),
        target=cur["actual"],
    )
    return add_request_features(cur)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--window-id", type=int)
    ap.add_argument("--alert-fingerprint", default="manual")
    ap.add_argument("--alert-name", default="")
    a = ap.parse_args()

    cfg = load_config()
    name, alias = cfg["model"]["name"], cfg["model"]["alias"]
    client = MlflowClient()
    champ = client.get_model_version_by_alias(name, alias)
    d = tempfile.mkdtemp()
    ref = {
        p: pd.read_csv(
            download_artifacts(
                run_id=champ.run_id, artifact_path=f"reference/{p}.csv.gz", dst_path=d
            )
        )
        for p in ("train", "test")
    }
    eng = engine()
    w = window(eng, a.window_id)
    cur = window_rows(eng, w)
    log.info(
        "champion v%s; вікно #%s (%s .. %s): %d рядків з фактом",
        champ.version,
        w["id"],
        w["window_start"],
        w["window_end"],
        len(cur),
    )

    train = pd.concat(
        [ref["train"], cur[ref["train"].columns.intersection(cur.columns)]], ignore_index=True
    )
    # вікно програється з відкладеного року, тож частина його рядків є і в test; такі рядки
    # з оцінки прибираємо, інакше кандидат оцінювався б на тому, на чому навчався
    seen = set(zip(cur["station"], cur["feature_date"].dt.strftime("%Y-%m-%d"), strict=True))
    test = ref["test"]
    test = test[
        [
            (s, d[:10]) not in seen
            for s, d in zip(test["station"], test["feature_date"], strict=True)
        ]
    ]
    log.info(
        "test для порівняння: %d рядків (%d перетинались з вікном)",
        len(test),
        len(ref["test"]) - len(test),
    )
    model = HistGradientBoostingRegressor(categorical_features=[0], **MODEL_PARAMS)
    model.fit(train[X_COLUMNS], train["target"])
    new = metrics(test["target"], model.predict(test[X_COLUMNS]), "test")
    old = metrics(test["target"], test["prediction"], "champion_test")
    # правило просування з design.md 5.4
    passed = (
        new["test_mae"] <= 0.98 * old["champion_test_mae"]
        and new["test_exceedance_recall"] >= old["champion_test_exceedance_recall"]
    )
    log.info(
        "test MAE: champion %.3f, кандидат %.3f; правило 5.4 %s",
        old["champion_test_mae"],
        new["test_mae"],
        "виконано" if passed else "не виконано",
    )

    mlflow.set_experiment(EXPERIMENT)
    tags = {
        "model_type": "candidate",
        "trigger": "alert",
        "alert_name": a.alert_name,
        "alert_fingerprint": a.alert_fingerprint,
        "drift_window_id": str(w["id"]),
        "parent_model_version": str(champ.version),
        "data_version": f"{champ.tags.get('data_version', '?')}+window{w['id']}",
        "git_commit": os.environ.get("GIT_COMMIT", "unknown"),
        "promotion_rule": "pass" if passed else "fail",
    }
    with mlflow.start_run(run_name="retrain-on-alert") as r:
        mlflow.set_tags(tags)
        mlflow.log_params(
            {
                **MODEL_PARAMS,
                "rows_train": len(train),
                "rows_window": len(cur),
                "rows_test": len(test),
            }
        )
        mlflow.log_metrics({**new, **old})
        info = mlflow.sklearn.log_model(
            model,
            name="model",
            signature=infer_signature(train[X_COLUMNS], model.predict(train[X_COLUMNS])),
            skops_trusted_types=SKOPS_TRUSTED,
        )
        with tempfile.TemporaryDirectory() as t:
            for part, df in (("train", train), ("test", test)):
                df = df.assign(prediction=model.predict(df[X_COLUMNS]))
                df[REFERENCE_COLUMNS].to_csv(f"{t}/{part}.csv.gz", index=False)
            mlflow.log_artifacts(t, artifact_path="reference")
    mv = mlflow.register_model(info.model_uri, name)
    for k, v in tags.items():
        client.set_model_version_tag(name, mv.version, k, v)
    client.set_registered_model_alias(name, "challenger", mv.version)
    log.info(
        "зареєстровано v%s з аліасом challenger (run %s); champion лишається v%s",
        mv.version,
        r.info.run_id,
        champ.version,
    )


if __name__ == "__main__":
    main()
