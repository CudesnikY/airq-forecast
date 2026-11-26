"""LLM-сервіс: відповідь на питання по корпусу нормативів (RAG з ЛР3).

Тонкий контейнер: шукає фрагменти в pgvector, будує промпт і звертається до vLLM по HTTP.
Сама модель живе поза кластером. Модель, файли промптів і top-k беруться з configs/rag.yaml,
у кластері цей файл і промпти монтуються з ConfigMap.

    uvicorn airq.serving.llm_app:app --port 8080
"""

from __future__ import annotations

import logging
import os
import threading
import time
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Response
from prometheus_client import Counter, Gauge, Histogram
from pydantic import BaseModel, Field
from sqlalchemy import text

from airq.rag import config, pipeline, prompts
from airq.serving.common import Loader, engine, ensure_schema, instrument

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger("airq.llm")

SERVICE = "llm-api"
PING_EVERY_S = float(os.environ.get("LLM_PING_EVERY_S", "30"))

LLM_LATENCY = Histogram(
    "airq_llm_latency_seconds",
    "Час відповіді LLM-сервера (без пошуку)",
    buckets=(0.1, 0.25, 0.5, 1, 2, 4, 8, 16),
)
TOKENS = Counter("airq_llm_tokens_total", "Токени за даними сервера", ["kind"])
TOP_SCORE = Histogram(
    "airq_retrieval_top_score",
    "Косинусна близькість найкращого фрагмента",
    buckets=(0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9),
)
LLM_UP = Gauge("airq_llm_backend_up", "1, якщо LLM-сервер відповідає")
backend = {"up": False}


def set_backend(up: bool) -> None:
    backend["up"] = up
    LLM_UP.set(int(up))


class AskRequest(BaseModel):
    question: str = Field(min_length=3, max_length=2000)


def load_rag() -> dict:
    cfg = config.load()
    eng = engine()
    ensure_schema(eng)
    st = pipeline.check_index(eng, cfg)  # індекс має відповідати конфігу, інакше не готові
    pipeline.retrieve(eng, cfg, "warm-up", 1)  # підвантажує модель ембедингів
    llm = pipeline.make_llm(cfg)
    llm.client.models.list()  # LLM-сервер доступний
    set_backend(True)
    prompt = prompts.load(cfg["prompts"]["rag"])
    info = {
        "llm_model": cfg["llm"]["model"],
        "llm_base_url": cfg["llm"]["base_url"],
        "embedding_model": cfg["embedding"]["model"],
        "top_k": cfg["retrieval"]["top_k"],
        "prompt": cfg["prompts"]["rag"],
        "prompt_sha256": prompt.sha256,
        "index_version": st["index_version"],
        "index_chunks": st["chunks"],
        "config_path": str(config.CONFIG_PATH),
    }
    return {"cfg": cfg, "engine": eng, "llm": llm, "prompt": prompt, "info": info, "summary": info}


loader = Loader("rag", load_rag)


def _ping_llm() -> None:
    """Якщо vLLM зник, под перестає бути ready і не отримує трафік, поки сервер не повернеться."""
    while True:
        time.sleep(PING_EVERY_S)
        if not loader.ready:
            continue
        try:
            loader.state["llm"].client.models.list()
            set_backend(True)
        except Exception as e:  # noqa: BLE001
            log.warning("LLM-сервер не відповідає: %s", e)
            set_backend(False)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    loader.start()
    threading.Thread(target=_ping_llm, name="ping-llm", daemon=True).start()
    yield


app = FastAPI(title="airq llm-api", version="lab4", lifespan=lifespan)
instrument(app, SERVICE)
set_backend(False)


@app.get("/livez")
def livez() -> dict:
    return {"status": "alive"}


@app.get("/health")
def health(response: Response) -> dict:
    if not loader.ready:
        response.status_code = 503
        return {"status": "loading", "error": loader.error}
    if not backend["up"]:
        response.status_code = 503
        return {"status": "llm backend down"}
    return {"status": "ready", "index_version": loader.state["info"]["index_version"]}


@app.get("/version")
def version() -> dict:
    if not loader.ready:
        raise HTTPException(503, "ще не готовий")
    return loader.state["info"]


@app.post("/ask")
def ask(req: AskRequest) -> dict:
    if not loader.ready:
        raise HTTPException(503, "ще не готовий")
    st = loader.state
    cfg, info = st["cfg"], st["info"]
    k = info["top_k"]
    t0 = time.perf_counter()
    hits = pipeline.retrieve(st["engine"], cfg, req.question, k)
    if hits:
        TOP_SCORE.observe(float(hits[0]["score"]))
    try:
        reply = pipeline.answer(st["llm"], st["prompt"], req.question, hits)
    except Exception as e:  # noqa: BLE001
        set_backend(False)
        raise HTTPException(502, f"LLM-сервер: {type(e).__name__}") from e
    LLM_LATENCY.observe(reply.latency_s)
    TOKENS.labels("prompt").inc(reply.tokens_in)
    TOKENS.labels("completion").inc(reply.tokens_out)
    rid = str(uuid.uuid4())
    total = time.perf_counter() - t0
    with st["engine"].begin() as con:
        con.execute(
            text(
                "INSERT INTO monitoring.llm_requests (request_id, question, answer, top_k, "
                "doc_ids, model, prompt_sha256, index_version, latency_s, tokens_in, tokens_out) "
                "VALUES (:id, :q, :a, :k, :docs, :m, :sha, :iv, :lat, :ti, :to)"
            ),
            {
                "id": rid,
                "q": req.question,
                "a": reply.text,
                "k": k,
                "docs": [h["doc_id"] for h in hits],
                "m": info["llm_model"],
                "sha": info["prompt_sha256"],
                "iv": info["index_version"],
                "lat": total,
                "ti": reply.tokens_in,
                "to": reply.tokens_out,
            },
        )
    return {
        "request_id": rid,
        "answer": reply.text,
        "sources": [
            {
                "doc_id": h["doc_id"],
                "pages": f"{h['page_start']}-{h['page_end']}",
                "score": round(float(h["score"]), 3),
            }
            for h in hits
        ],
        "model": info["llm_model"],
        "top_k": k,
        "latency_s": round(total, 3),
    }
