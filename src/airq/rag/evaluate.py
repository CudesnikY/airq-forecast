"""Оцінка RAG з логуванням у MLflow.

uv run python -m airq.rag.evaluate retrieval --k 1 3 5
uv run python -m airq.rag.evaluate answers --k 0      # LLM без пошуку (baseline)
uv run python -m airq.rag.evaluate answers --k 3
uv run python -m airq.rag.evaluate ablation           # усі k з конфігу + таблиця
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import platform
import tempfile
from pathlib import Path

import mlflow
import numpy as np
import yaml

from airq.lineage import ROOT, git_commit, git_is_dirty
from airq.rag import config, index, metrics, pipeline
from airq.rag import prompts as P

OUT = ROOT / "reports" / "lab3"
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpx2").setLevel(logging.WARNING)


def questions(cfg: dict) -> tuple[list[dict], str]:
    p = config.path(cfg["eval"]["questions"])
    raw = p.read_bytes()
    return yaml.safe_load(raw), hashlib.sha256(raw).hexdigest()[:12]


def common(cfg: dict, qs_sha: str, n: int) -> tuple[dict, dict]:
    params = {
        "embedding_model": cfg["embedding"]["model"],
        "chunk_size": cfg["chunk"]["size"],
        "chunk_overlap": cfg["chunk"]["overlap"],
        "index_version": pipeline.expected_index_version(cfg),
        "eval_set_sha": qs_sha,
        "eval_questions": n,
    }
    tags = {
        "lab": "3",
        "git_commit": git_commit(),
        "git_dirty": str(git_is_dirty()).lower(),
        "corpus_version": pipeline.corpus_version(cfg),
    }
    return params, tags


def run_retrieval(cfg: dict, ks: list[int]) -> list[dict]:
    eng = index.engine()
    pipeline.check_index(eng, cfg)
    qs, sha = questions(cfg)
    kmax = max(ks)
    hits = {q["id"]: pipeline.retrieve(eng, cfg, q["question"], kmax) for q in qs}
    ranks = [metrics.first_relevant_rank(hits[q["id"]], q["relevant"]) for q in qs]
    params, tags = common(cfg, sha, len(qs))
    mlflow.set_experiment(cfg["eval"]["experiment"])
    out = []
    for k in ks:
        hr, mrr = metrics.hit_rate_and_mrr(ranks, k)
        with mlflow.start_run(run_name=f"retrieval-k{k}") as r:
            mlflow.set_tags({**tags, "kind": "retrieval"})
            mlflow.log_params({**params, "top_k": k})
            mlflow.log_metrics({"hit_rate": hr, "mrr": mrr})
            detail = [
                {"id": q["id"], "rank": rk, "retrieved": [h["id"] for h in hits[q["id"]][:k]]}
                for q, rk in zip(qs, ranks, strict=True)
            ]
            mlflow.log_dict(detail, "retrieval_detail.json")
        print(f"retrieval k={k}: hit_rate={hr:.3f} mrr={mrr:.3f} (run {r.info.run_id})")
        out.append({"top_k": k, "hit_rate": hr, "mrr": mrr, "run_id": r.info.run_id})
    return out


def run_answers(cfg: dict, k: int, limit: int | None = None) -> dict:
    eng = index.engine()
    if k > 0:
        pipeline.check_index(eng, cfg)
    qs, sha = questions(cfg)
    qs = qs[:limit] if limit else qs
    llm = pipeline.make_llm(cfg)
    judge = pipeline.make_llm(cfg)
    judge.model = os.environ.get("JUDGE_MODEL", llm.model)
    prompt = P.load(cfg["prompts"]["rag" if k > 0 else "closed_book"])
    jprompt = P.load(cfg["prompts"]["judge"])

    rows = []
    for q in qs:
        hits = pipeline.retrieve(eng, cfg, q["question"], k)
        rep = pipeline.answer(llm, prompt, q["question"], hits)
        jrep = judge.complete(
            jprompt.render(question=q["question"], reference=q["reference"], answer=rep.text),
            max_tokens=120,
        )
        score, reason = metrics.parse_judge(jrep.text)
        rows.append({
            "id": q["id"], "question": q["question"], "answer": rep.text,
            "retrieved": [h["id"] for h in hits],
            "rank": metrics.first_relevant_rank(hits, q["relevant"]) if hits else None,
            "judge_score": score, "judge_reason": reason,
            "key_fact_recall": metrics.key_fact_recall(rep.text, q["key_facts"]),
            "tokens_in": rep.tokens_in, "tokens_out": rep.tokens_out, "latency_s": rep.latency_s,
            "judge_tokens_in": jrep.tokens_in, "judge_tokens_out": jrep.tokens_out,
            "judge_latency_s": jrep.latency_s,
        })  # fmt: skip
        print(f"{q['id']} k={k} judge={score} facts={rows[-1]['key_fact_recall']:.2f} "
              f"{rep.latency_s:.2f}s in={rep.tokens_in} out={rep.tokens_out}")  # fmt: skip

    scored = [r["judge_score"] for r in rows if r["judge_score"] is not None]
    lat = [r["latency_s"] for r in rows]
    m = {
        "answer_score": float(np.mean(scored)) / 2 if scored else 0.0,
        "judge_score_mean": float(np.mean(scored)) if scored else 0.0,
        "judge_parse_failures": len(rows) - len(scored),
        "key_fact_recall": float(np.mean([r["key_fact_recall"] for r in rows])),
        **metrics.latency_stats(lat),
        "calls": len(rows),
        "tokens_in_total": sum(r["tokens_in"] for r in rows),
        "tokens_out_total": sum(r["tokens_out"] for r in rows),
        "tokens_in_per_call": float(np.mean([r["tokens_in"] for r in rows])),
        "tokens_out_per_call": float(np.mean([r["tokens_out"] for r in rows])),
        "compute_seconds_total": float(sum(lat)),
        "judge_compute_seconds_total": float(sum(r["judge_latency_s"] for r in rows)),
        "cost_usd": 0.0,  # локальний інференс: гроші не платимо, ресурс = час GPU вище
    }
    if k > 0:
        ranks = [r["rank"] for r in rows]
        m["hit_rate"], m["mrr"] = metrics.hit_rate_and_mrr(ranks, k)

    params, tags = common(cfg, sha, len(rows))
    params.update({
        "llm_model": llm.model, "llm_base_url": cfg["llm"]["base_url"],
        "temperature": llm.temperature, "max_tokens": llm.max_tokens, "top_k": k,
        "prompt_file": prompt.file, "prompt_sha256": prompt.sha256,
        "judge_model": judge.model, "judge_prompt_file": jprompt.file,
        "judge_prompt_sha256": jprompt.sha256,
        "hardware": os.environ.get("LLM_HARDWARE", platform.machine()),
    })  # fmt: skip
    mlflow.set_experiment(cfg["eval"]["experiment"])
    name = f"answers-k{k}" if k > 0 else "llm-closed-book"
    with mlflow.start_run(run_name=name) as r:
        mlflow.set_tags({**tags, "kind": "answers", "inference": "local-vllm"})
        mlflow.log_params(params)
        mlflow.log_metrics(m)
        mlflow.log_artifact(str(config.path(prompt.file)), "prompts")
        mlflow.log_artifact(str(config.path(jprompt.file)), "prompts")
        with tempfile.TemporaryDirectory() as tmp:
            f = Path(tmp) / "answers.jsonl"
            f.write_text("\n".join(json.dumps(x, ensure_ascii=False) for x in rows), "utf-8")
            mlflow.log_artifact(str(f))
    print(
        f"{name}: answer_score={m['answer_score']:.3f} key_facts={m['key_fact_recall']:.3f} "
        f"p50={m['latency_p50_s']:.2f}s p95={m['latency_p95_s']:.2f}s (run {r.info.run_id})"
    )
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / f"{name}.jsonl").write_text(
        "\n".join(json.dumps(x, ensure_ascii=False) for x in rows), encoding="utf-8"
    )
    return {"top_k": k, "run_id": r.info.run_id, **m}


def ablation(cfg: dict) -> None:
    ks = cfg["retrieval"]["ablation_top_k"]
    retr = {x["top_k"]: x for x in run_retrieval(cfg, [k for k in ks if k > 0])}
    rows = []
    for k in ks:
        a = run_answers(cfg, k)
        rows.append(
            {**a, **({"hit_rate": retr[k]["hit_rate"], "mrr": retr[k]["mrr"]} if k else {})}
        )
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "ablation.json").write_text(json.dumps(rows, indent=2, ensure_ascii=False), "utf-8")
    lines = [
        "| top_k | hit rate | MRR | answer score (judge) | key-fact recall | p50, s | p95, s "
        "| tokens in / call | tokens out / call |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for r in rows:
        hr = f"{r['hit_rate']:.3f}" if "hit_rate" in r else "—"
        mrr = f"{r['mrr']:.3f}" if "mrr" in r else "—"
        lines.append(
            f"| {r['top_k']} | {hr} | {mrr} | {r['answer_score']:.3f} "
            f"| {r['key_fact_recall']:.3f} | {r['latency_p50_s']:.2f} | {r['latency_p95_s']:.2f} "
            f"| {r['tokens_in_per_call']:.0f} | {r['tokens_out_per_call']:.0f} |"
        )
    (OUT / "ablation.md").write_text("\n".join(lines) + "\n", "utf-8")
    print("\n".join(lines))


def main() -> None:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("retrieval")
    r.add_argument("--k", type=int, nargs="+", default=[1, 3, 5])
    a = sub.add_parser("answers")
    a.add_argument("--k", type=int, default=None)
    a.add_argument("--limit", type=int, default=None)
    sub.add_parser("ablation")
    args = ap.parse_args()
    cfg = config.load()
    if args.cmd == "retrieval":
        run_retrieval(cfg, args.k)
    elif args.cmd == "answers":
        run_answers(cfg, cfg["retrieval"]["top_k"] if args.k is None else args.k, args.limit)
    else:
        ablation(cfg)


if __name__ == "__main__":
    main()
