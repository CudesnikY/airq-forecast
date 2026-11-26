"""Приймач webhook від Alertmanager: на сповіщення про дрейф створює Job перенавчання (stretch).

Alertmanager повторює сповіщення, поки воно активне, тому ім'я Job виводиться з відбитка
сповіщення і часу його початку: повтор того самого сповіщення отримує 409 і нового запуску
не буде. Нове спрацювання (після того як попереднє закрилось) дає новий Job.

    uvicorn airq.monitoring.alert_hook:app --port 8080
    ALERT_HOOK_DRY_RUN=1 ...   # не звертатись до Kubernetes, лише логувати маніфест
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
from pathlib import Path

import requests
from fastapi import FastAPI, Request
from prometheus_client import Counter

from airq.serving.common import instrument

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger("airq.alert_hook")

ACTION_ALERTS = set(os.environ.get("ACTION_ALERTS", "AirqInputDrift").split(","))
NAMESPACE = os.environ.get("POD_NAMESPACE", "airq")
JOB_IMAGE = os.environ.get("JOB_IMAGE", "airq/monitor:lab4")
DRY_RUN = os.environ.get("ALERT_HOOK_DRY_RUN") == "1"
SA = Path("/var/run/secrets/kubernetes.io/serviceaccount")

JOBS = Counter("airq_alert_hook_jobs_total", "Job перенавчання від сповіщень", ["result"])

app = FastAPI(title="airq alert-hook", version="lab4")
instrument(app, "alert-hook")


def job_name(alert: dict) -> str:
    key = f"{alert.get('fingerprint', '')}|{alert.get('startsAt', '')}"
    return "retrain-" + hashlib.sha1(key.encode()).hexdigest()[:10]


def _from(kind: str, name: str, key: str) -> dict:
    return {"name": key, "valueFrom": {kind: {"name": name, "key": key}}}


def job_manifest(name: str, alert: dict) -> dict:
    labels = alert.get("labels", {})
    args = [
        "python",
        "-m",
        "airq.monitoring.retrain",
        "--alert-fingerprint",
        alert.get("fingerprint", ""),
        "--alert-name",
        labels.get("alertname", ""),
    ]
    return {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {
            "name": name,
            "namespace": NAMESPACE,
            "labels": {"app": "retrain", "trigger": "alert"},
            "annotations": {
                "airq/alertname": labels.get("alertname", ""),
                "airq/alert-starts-at": alert.get("startsAt", ""),
                "airq/alert-fingerprint": alert.get("fingerprint", ""),
            },
        },
        "spec": {
            "backoffLimit": 0,
            "ttlSecondsAfterFinished": 86400,
            "template": {
                "metadata": {"labels": {"app": "retrain", "trigger": "alert"}},
                "spec": {
                    "restartPolicy": "Never",
                    "containers": [
                        {
                            "name": "retrain",
                            "image": JOB_IMAGE,
                            "imagePullPolicy": "Never",  # локальний образ у minikube
                            "command": args,
                            "env": [
                                {
                                    "name": "AIRQ_MONITORING_CONFIG",
                                    "value": "/app/configs/monitoring.yaml",
                                },
                                _from("configMapKeyRef", "airq-env", "MLFLOW_TRACKING_URI"),
                                _from("secretKeyRef", "airq-secrets", "AIRQ_WAREHOUSE_URL"),
                            ],
                            "volumeMounts": [
                                {
                                    "name": "monitoring-config",
                                    "mountPath": "/app/configs/monitoring.yaml",
                                    "subPath": "monitoring.yaml",
                                }
                            ],
                            "resources": {
                                "requests": {"cpu": "500m", "memory": "1Gi"},
                                "limits": {"memory": "2Gi"},
                            },
                        }
                    ],
                    "volumes": [
                        {
                            "name": "monitoring-config",
                            "configMap": {"name": "airq-monitoring-config"},
                        }
                    ],
                },
            },
        },
    }


def create_job(manifest: dict) -> str:
    if DRY_RUN:
        log.info("dry run, Job не створено:\n%s", json.dumps(manifest, indent=1)[:2000])
        return "dry-run"
    token = (SA / "token").read_text()
    r = requests.post(
        f"https://kubernetes.default.svc/apis/batch/v1/namespaces/{NAMESPACE}/jobs",
        json=manifest,
        headers={"Authorization": f"Bearer {token}"},
        verify=str(SA / "ca.crt"),
        timeout=10,
    )
    if r.status_code == 409:
        return "exists"
    r.raise_for_status()
    return "created"


@app.get("/health")
def health() -> dict:
    return {"status": "ready"}


@app.get("/livez")
def livez() -> dict:
    return {"status": "alive"}


@app.post("/alertmanager")
async def alertmanager(request: Request) -> dict:
    payload = await request.json()
    results = []
    for alert in payload.get("alerts", []):
        name = alert.get("labels", {}).get("alertname")
        if alert.get("status") != "firing" or name not in ACTION_ALERTS:
            continue
        job = job_name(alert)
        try:
            res = create_job(job_manifest(job, alert))
        except Exception as e:  # noqa: BLE001
            log.exception("не вдалося створити Job %s", job)
            res = f"error: {e}"
        JOBS.labels(res.split(":")[0]).inc()
        log.info("сповіщення %s (%s): Job %s -> %s", name, alert.get("startsAt"), job, res)
        results.append({"alert": name, "job": job, "result": res})
    return {"handled": results}
