"""Шлях запиту: питання -> top-k фрагментів -> промпт з фрагментами -> відповідь."""

from __future__ import annotations

from airq.lineage import data_version
from airq.rag import config, embed, index
from airq.rag.llm import LLM, Reply
from airq.rag.prompts import Prompt


def corpus_version(cfg: dict) -> str:
    """Версія корпусу: хеш DVC каталогу corpus/raw (як data_version у ЛР2)."""
    return data_version(config.path(cfg["corpus"]["dir"] + ".dvc"))


def expected_index_version(cfg: dict) -> str:
    return config.index_version(cfg, corpus_version(cfg))


def check_index(eng, cfg: dict) -> dict:
    """Індекс має бути побудований з тим самим конфігом, з яким ми питаємо."""
    st = index.stats(eng, cfg["index"]["table"])
    want = expected_index_version(cfg)
    if st["mixed"] or st["index_version"] != want:
        raise RuntimeError(
            f"індекс {st['index_version']} не відповідає конфігу ({want}); виконайте make ingest"
        )
    return st


def retrieve(eng, cfg: dict, question: str, k: int) -> list[dict]:
    if k <= 0:
        return []
    qv = embed.embed([question], cfg)[0]
    return index.search(eng, cfg["index"]["table"], qv, k)


def format_context(hits: list[dict]) -> str:
    return "\n\n".join(
        f"[{i}] ({h['doc_id']}, p. {h['page_start']}-{h['page_end']}) {h['text']}"
        for i, h in enumerate(hits, 1)
    )


def answer(llm: LLM, prompt: Prompt, question: str, hits: list[dict]) -> Reply:
    if hits:
        return llm.complete(prompt.render(question=question, context=format_context(hits)))
    return llm.complete(prompt.render(question=question))


def make_llm(cfg: dict) -> LLM:
    c = cfg["llm"]
    return LLM(c["base_url"], c["model"], c["temperature"], c["max_tokens"])
