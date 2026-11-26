"""ЛР4: сервіси, моніторинг дрейфу, сповіщення. Без MLflow, PostgreSQL і кластера."""

from __future__ import annotations

import contextlib

import numpy as np
import pandas as pd
import pytest
import yaml

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

from airq.features import FEATURE_COLUMNS, MODEL_INPUT_COLUMNS  # noqa: E402
from airq.lineage import ROOT  # noqa: E402

FEATURES = {c: 10.0 for c in FEATURE_COLUMNS}
REQUEST = {"station": "Dongsi", "feature_date": "2016-12-31", "features": FEATURES}


class FakeEngine:
    """Записує SQL замість PostgreSQL."""

    def __init__(self):
        self.calls = []

    @contextlib.contextmanager
    def begin(self):
        outer = self

        class Con:
            def execute(self, stmt, params=None):
                outer.calls.append((str(stmt), params))
                return type("R", (), {"rowcount": 1})()

        yield Con()


class ConstModel:
    def __init__(self):
        self.seen = None

    def predict(self, X):
        self.seen = X
        return np.full(len(X), 80.0)


@pytest.fixture
def ml():
    from airq.serving import ml_app

    saved = ml_app.loader.state
    yield ml_app
    ml_app.loader.state = saved


def test_not_ready_until_model_loaded(ml):
    ml.loader.state = None
    c = TestClient(ml.app)
    assert c.get("/livez").status_code == 200
    assert c.get("/health").status_code == 503  # под не отримує трафік
    assert c.post("/predict", json=REQUEST).status_code == 503


def test_predict_logs_request(ml):
    model, eng = ConstModel(), FakeEngine()
    ml.loader.state = {
        "model": model,
        "engine": eng,
        "info": {"model_name": "m", "model_version": "7", "data_version": "abc"},
    }
    c = TestClient(ml.app)
    assert c.get("/health").json()["model_version"] == "7"
    r = c.post("/predict", json=REQUEST, headers={"X-Request-Source": "test"})
    assert r.status_code == 200
    body = r.json()
    assert body["forecast_date"] == "2017-01-01"
    assert body["exceedance"] is True and body["model_version"] == "7"
    # порядок колонок як при навчанні, календар цільової доби D+1
    assert list(model.seen.columns) == MODEL_INPUT_COLUMNS
    assert model.seen["month"].iloc[0] == 1
    sql, params = eng.calls[0]
    assert "monitoring.predictions" in sql and params["src"] == "test"
    assert c.post("/predict", json={**REQUEST, "station": "Nowhere"}).status_code == 422
    assert "airq_requests_total" in c.get("/metrics").text


def test_evidently_scores_shifted_feature():
    from airq.monitoring.drift import load_config, parse, run_report

    cfg = load_config()
    rng = np.random.default_rng(0)

    def frame(n, shift=1.0):
        df = pd.DataFrame({c: rng.gamma(2.0, 20.0, n) for c in FEATURE_COLUMNS})
        df["station"] = rng.choice(["Dongsi", "Tiantan"], n)
        df["prediction"] = rng.gamma(2.0, 20.0, n)
        m = rng.random(n) < 0.3
        df.loc[m, "pm25_mean"] *= shift
        return df

    res = parse(run_report(frame(3000), frame(300, shift=2.0), cfg), cfg)
    assert set(res["score"]) == {*FEATURE_COLUMNS, "prediction"}
    assert res["score"]["pm25_mean"] > cfg["alert"]["threshold"]
    others = [v for k, v in res["score"].items() if k != "pm25_mean"]
    assert max(others) < cfg["alert"]["threshold"]
    assert 0 <= res["share"] <= 1 and "station" in res["pvalue"]


def test_alert_rule_uses_published_threshold():
    rules = yaml.safe_load((ROOT / "k8s" / "monitoring" / "alert-rules.yml").read_text("utf-8"))
    drift = next(r for g in rules["groups"] for r in g["rules"] if r["alert"] == "AirqInputDrift")
    assert "airq_drift_alert_threshold" in drift["expr"] and "airq_drift_score" in drift["expr"]


def test_alertmanager_config(monkeypatch):
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "ram", ROOT / "scripts" / "render_alertmanager.py"
    )
    ram = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(ram)
    with_chat = ram.render("123")
    tg = with_chat["receivers"][1]["telegram_configs"][0]
    assert tg["chat_id"] == 123 and "bot_token" not in tg and tg["bot_token_file"]
    assert "telegram_configs" not in ram.render(None)["receivers"][0]


def test_alert_hook_dedup(monkeypatch):
    monkeypatch.setenv("ALERT_HOOK_DRY_RUN", "1")
    from airq.monitoring import alert_hook

    monkeypatch.setattr(alert_hook, "DRY_RUN", True)
    a = {
        "status": "firing",
        "labels": {"alertname": "AirqInputDrift"},
        "fingerprint": "f1",
        "startsAt": "2026-11-26T10:00:00Z",
    }
    assert alert_hook.job_name(a) == alert_hook.job_name(dict(a))
    assert alert_hook.job_name(a) != alert_hook.job_name({**a, "startsAt": "2026-11-26T11:00:00Z"})
    c = TestClient(alert_hook.app)
    other = {**a, "labels": {"alertname": "AirqServiceDown"}}
    resolved = {**a, "status": "resolved"}
    r = c.post("/alertmanager", json={"alerts": [a, other, resolved]}).json()
    assert [h["alert"] for h in r["handled"]] == ["AirqInputDrift"]
    job = alert_hook.job_manifest("retrain-x", a)
    assert job["metadata"]["labels"]["trigger"] == "alert"


def test_replay_injection():
    import importlib.util

    spec = importlib.util.spec_from_file_location("replay", ROOT / "scripts" / "replay.py")
    replay = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(replay)
    df = pd.DataFrame({c: np.ones(1000) for c in FEATURE_COLUMNS})
    out, mask = replay.inject(df, np.random.default_rng(0), ["pm25_mean"], 2.0, 0.3)
    assert 0.25 < mask.mean() < 0.35
    assert (out.loc[mask, "pm25_mean"] == 2).all() and (out.loc[~mask, "pm25_mean"] == 1).all()
    assert (out["pm10_mean"] == 1).all()
