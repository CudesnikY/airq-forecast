"""Програвання відкладених рядків через /predict ML-сервісу (поточне вікно моніторингу).

Рядки беруться з відкладеного року (validation + test, 2016-03-01..2017-02-27), на якому модель
не навчалась. Режим baseline шле їх без змін, режим shift вносить зсув з configs/monitoring.yaml:
у частці fraction рядків усі ознаки PM2.5 множаться на factor (збій калібрування датчика).
Після кожного прогнозу шле факт D+1 у /feedback: у реальності він приходить через добу,
тут час стиснуто, щоб у вікні була якість моделі.

    uv run python scripts/replay.py --mode baseline
    uv run python scripts/replay.py --mode shift
"""

from __future__ import annotations

import argparse
import json
import math
import time
from datetime import UTC, datetime

import numpy as np
import pandas as pd
import requests
import yaml

from airq.features import FEATURE_COLUMNS
from airq.lineage import ROOT
from airq.train import build_dataset, split

CFG = yaml.safe_load((ROOT / "configs" / "monitoring.yaml").read_text(encoding="utf-8"))


def held_out() -> pd.DataFrame:
    cache = ROOT / ".cache" / "held_out.csv.gz"
    if cache.exists():
        return pd.read_csv(cache, parse_dates=["feature_date"])
    parts = split(build_dataset(ROOT / "data" / "raw"))
    df = pd.concat([parts["validation"], parts["test"]], ignore_index=True)
    df = df[["station", "feature_date", *FEATURE_COLUMNS, "target"]]
    cache.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(cache, index=False)
    return df


def inject(df: pd.DataFrame, rng, features, factor: float, fraction: float):
    mask = rng.random(len(df)) < fraction
    out = df.copy()
    out.loc[mask, features] = out.loc[mask, features] * factor
    return out, mask


def wait_for_window(minutes: int, offset_s: int = 60, need_s: int = 150) -> None:
    """Почати пачку всередині одного вікна CronJob.

    Задача стартує на межі вікна (кожні `minutes` хв) і бере запити за попередні `minutes` хв.
    Під з задачею запускається не миттєво, тому пачку починаємо через offset_s після межі і лише
    якщо до наступної межі лишається щонайменше need_s; інакше чекаємо наступного вікна.
    """
    period = minutes * 60
    into = time.time() % period
    if offset_s <= into <= period - need_s:
        return
    wait = (offset_s - into) % period
    print(f"чекаю {wait:.0f} с, щоб пачка потрапила в одне вікно моніторингу", flush=True)
    time.sleep(wait)


def clean(v):
    return None if v is None or (isinstance(v, float) and math.isnan(v)) else float(v)


def main() -> None:
    inj = CFG["injection"]
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default="http://localhost:8080")
    ap.add_argument("--mode", choices=["baseline", "shift"], required=True)
    ap.add_argument("--rows", type=int, default=inj["rows_per_window"])
    ap.add_argument("--factor", type=float, default=inj["factor"])
    ap.add_argument("--fraction", type=float, default=inj["fraction"])
    ap.add_argument("--seed", type=int, default=None, help="за замовчуванням 1 / 2 для режимів")
    ap.add_argument("--align", action="store_true", help="почати на початку вікна CronJob")
    ap.add_argument("--no-labels", action="store_true")
    a = ap.parse_args()

    seed = a.seed if a.seed is not None else {"baseline": 1, "shift": 2}[a.mode]
    rng = np.random.default_rng(seed)
    rows = held_out().sample(a.rows, random_state=seed).reset_index(drop=True)
    mask = np.zeros(len(rows), bool)
    if a.mode == "shift":
        rows, mask = inject(rows, rng, inj["features"], a.factor, a.fraction)
    if a.align:
        wait_for_window(CFG["window"]["minutes"])

    s = requests.Session()
    started = datetime.now(UTC)
    lat, errors = [], 0
    for i, r in rows.iterrows():
        body = {
            "station": r["station"],
            "feature_date": str(pd.Timestamp(r["feature_date"]).date()),
            "features": {c: clean(r[c]) for c in FEATURE_COLUMNS},
        }
        t0 = time.perf_counter()
        resp = s.post(
            f"{a.url}/predict", json=body, headers={"X-Request-Source": f"replay-{a.mode}"}
        )
        lat.append(time.perf_counter() - t0)
        if resp.status_code != 200:
            errors += 1
            continue
        if not a.no_labels:
            s.post(
                f"{a.url}/feedback",
                json={"request_id": resp.json()["request_id"], "actual": float(r["target"])},
            )
        if (i + 1) % 100 == 0:
            print(f"{i + 1}/{len(rows)}", flush=True)
    finished = datetime.now(UTC)

    manifest = {
        "mode": a.mode,
        "rows": len(rows),
        "errors": errors,
        "seed": seed,
        "source": "held-out 2016-03-01..2017-02-27 (validation + test)",
        "started_utc": started.isoformat(timespec="seconds"),
        "finished_utc": finished.isoformat(timespec="seconds"),
        "latency_p50_ms": round(float(np.percentile(lat, 50)) * 1000, 1),
        "latency_p95_ms": round(float(np.percentile(lat, 95)) * 1000, 1),
    }
    if a.mode == "shift":
        manifest |= {
            "transformation": f"{', '.join(inj['features'])} x {a.factor}",
            "description": inj["description"],
            "fraction": a.fraction,
            "affected_rows": int(mask.sum()),
        }
    out = ROOT / "reports" / "lab4" / f"replay_{a.mode}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps(manifest, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
