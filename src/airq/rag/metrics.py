"""Метрики пошуку і відповідей."""

from __future__ import annotations

import json
import re

import numpy as np


def is_relevant(hit: dict, relevant: list[dict]) -> bool:
    """Фрагмент релевантний, якщо він з потрібного документа і перетинає потрібні сторінки."""
    for r in relevant:
        if hit["doc_id"] == r["doc"] and any(
            hit["page_start"] <= p <= hit["page_end"] for p in r["pages"]
        ):
            return True
    return False


def first_relevant_rank(hits: list[dict], relevant: list[dict]) -> int | None:
    for i, h in enumerate(hits, 1):
        if is_relevant(h, relevant):
            return i
    return None


def hit_rate_and_mrr(ranks: list[int | None], k: int) -> tuple[float, float]:
    hit = [r is not None and r <= k for r in ranks]
    rr = [1.0 / r if r is not None and r <= k else 0.0 for r in ranks]
    return float(np.mean(hit)), float(np.mean(rr))


def normalize(s: str) -> str:
    s = s.lower().replace("μ", "µ").replace("³", "3").replace("–", "-").replace("’", "'")
    s = re.sub(r"(?<=\d)[   ](?=\d{3}\b)", "", s)  # 1 000 -> 1000
    return re.sub(r"\s+", " ", s)


def key_fact_recall(answer: str, facts: list[str]) -> float:
    a = normalize(answer)
    return sum(normalize(f) in a for f in facts) / len(facts)


def parse_judge(text: str) -> tuple[int | None, str]:
    m = re.search(r"\{.*\}", text, re.S)
    if m:
        try:
            d = json.loads(m.group(0))
            s = int(d.get("score"))
            if s in (0, 1, 2):
                return s, str(d.get("reason", ""))
        except (ValueError, TypeError):
            pass
    m = re.search(r'"?score"?\s*[:=]\s*([012])', text)
    return (int(m.group(1)), "") if m else (None, text[:200])


def latency_stats(lat: list[float]) -> dict[str, float]:
    a = np.asarray(lat)
    return {
        "latency_p50_s": float(np.percentile(a, 50)),
        "latency_p95_s": float(np.percentile(a, 95)),
        "latency_mean_s": float(a.mean()),
        "latency_cold_s": float(a[0]),
    }
