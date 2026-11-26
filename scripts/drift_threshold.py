"""Вибір порогу сповіщення про дрейф: що робить внесений зсув з метрикою, до того як обрати поріг.

Імітує багато вікон по 300 запитів з відкладеного року: без змін (як baseline у replay.py)
і зі зсувом з configs/monitoring.yaml. Для кожного вікна рахує те саме, що задача дрейфу:
нормовану відстань Вассерштейна для pm25_mean (як Evidently: W1 / std reference), p-value
тесту Колмогорова-Смирнова і частку числових ознак з p < 0.05.

    uv run --group monitor python scripts/drift_threshold.py
"""

from __future__ import annotations

import json

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import yaml
from scipy.stats import ks_2samp, wasserstein_distance

from airq.features import FEATURE_COLUMNS
from airq.lineage import ROOT
from airq.train import build_dataset, split

CFG = yaml.safe_load((ROOT / "configs" / "monitoring.yaml").read_text(encoding="utf-8"))
OUT = ROOT / "reports" / "lab4"
N_WINDOWS = 500
THRESHOLDS = [0.10, 0.12, 0.15, 0.20, 0.25]


def simulate(ref, held, feature, factor, fraction, n, rng):
    a = ref[feature].dropna().to_numpy()
    sd = a.std()
    ref_cols = {c: ref[c].dropna().to_numpy() for c in FEATURE_COLUMNS}
    rows = []
    for _ in range(N_WINDOWS):
        cur = held.sample(n, random_state=int(rng.integers(1 << 31))).copy()
        if factor != 1.0:
            m = rng.random(n) < fraction
            cur.loc[m, CFG["injection"]["features"]] *= factor
        b = cur[feature].dropna().to_numpy()
        p = {c: ks_2samp(ref_cols[c], cur[c].dropna()).pvalue for c in FEATURE_COLUMNS}
        rows.append(
            {
                "wasserstein": wasserstein_distance(a, b) / sd,
                "ks_pvalue": p[feature],
                "share_drifted": np.mean([v < 0.05 for v in p.values()]),
            }
        )
    return pd.DataFrame(rows)


def main() -> None:
    inj, alert = CFG["injection"], CFG["alert"]
    parts = split(build_dataset(ROOT / "data" / "raw"))
    ref = parts["train"]
    held = pd.concat([parts["validation"], parts["test"]], ignore_index=True)
    n, f = inj["rows_per_window"], alert["feature"]
    rng = np.random.default_rng(0)
    runs = {
        "без зсуву": simulate(ref, held, f, 1.0, 0, n, rng),
        "×1.5 у 30 %": simulate(ref, held, f, 1.5, inj["fraction"], n, rng),
        f"×{inj['factor']:g} у {inj['fraction']:.0%}".replace("%", " %"): simulate(
            ref, held, f, inj["factor"], inj["fraction"], n, rng
        ),
    }
    lines = [
        f"# Поріг сповіщення про дрейф ({f})",
        "",
        f"{N_WINDOWS} вікон по {n} рядків з відкладеного року; reference = train "
        f"({len(ref)} рядків). Частка вікон, де метрика перетнула поріг.",
        "",
        "| Поріг W1/σ | " + " | ".join(runs) + " |",
        "|---|" + "---|" * len(runs),
    ]
    for t in THRESHOLDS:
        lines.append(
            f"| {t:.2f} | "
            + " | ".join(f"{(r['wasserstein'] > t).mean():.1%}" for r in runs.values())
            + " |"
        )
    lines += ["", "| Метрика | " + " | ".join(runs) + " |", "|---|" + "---|" * len(runs)]
    lines.append(
        f"| медіана W1/σ {f} | "
        + " | ".join(f"{r['wasserstein'].median():.3f}" for r in runs.values())
        + " |"
    )
    lines.append(
        f"| KS p < 0.05 для {f} | "
        + " | ".join(f"{(r['ks_pvalue'] < 0.05).mean():.0%}" for r in runs.values())
        + " |"
    )
    lines.append(
        "| частка ознак з дрейфом ≥ 0.5 | "
        + " | ".join(f"{(r['share_drifted'] >= 0.5).mean():.0%}" for r in runs.values())
        + " |"
    )
    lines.append(
        "| медіана частки ознак з дрейфом | "
        + " | ".join(f"{r['share_drifted'].median():.2f}" for r in runs.values())
        + " |"
    )
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "threshold.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    summary = {
        k: {
            "wasserstein_median": float(r["wasserstein"].median()),
            **{f"above_{t}": float((r["wasserstein"] > t).mean()) for t in THRESHOLDS},
        }
        for k, r in runs.items()
    }
    (OUT / "threshold.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False))

    fig, ax = plt.subplots(figsize=(8, 4))
    for (k, r), c in zip(runs.items(), ["#4C72B0", "#DD8452", "#C44E52"], strict=True):
        ax.hist(r["wasserstein"], bins=40, alpha=0.55, label=k, color=c)
    ax.axvline(alert["threshold"], color="black", ls="--", label=f"поріг {alert['threshold']}")
    ax.set_xlabel(f"нормована відстань Вассерштейна, {f}")
    ax.set_ylabel("кількість вікон")
    ax.legend()
    fig.tight_layout()
    fig.savefig(OUT / "threshold.png", dpi=150)
    print("\n".join(lines))


if __name__ == "__main__":
    main()
