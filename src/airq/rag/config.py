"""Читання configs/rag.yaml. Це єдине місце, де задаються параметри RAG."""

from __future__ import annotations

import hashlib
import json
import os
from functools import lru_cache
from pathlib import Path

import yaml

from airq.lineage import ROOT

# інший конфіг (наприклад, для експерименту) можна вказати через AIRQ_RAG_CONFIG
CONFIG_PATH = Path(os.environ.get("AIRQ_RAG_CONFIG", ROOT / "configs" / "rag.yaml"))


@lru_cache
def load() -> dict:
    cfg = yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8"))
    # LLM можна перевизначити змінними оточення (.env), щоб не правити конфіг під кожну машину
    cfg["llm"]["model"] = os.environ.get("LLM_MODEL", cfg["llm"]["model"])
    cfg["llm"]["base_url"] = os.environ.get("LLM_BASE_URL", cfg["llm"]["base_url"])
    return cfg


def path(rel: str) -> Path:
    return ROOT / rel


def index_version(cfg: dict | None = None, corpus_version: str = "") -> str:
    """Хеш усього, від чого залежить індекс: корпус, нарізка, модель ембедингів."""
    cfg = cfg or load()
    key = json.dumps(
        {"corpus": corpus_version, "chunk": cfg["chunk"], "embedding": cfg["embedding"]},
        sort_keys=True,
    )
    return hashlib.sha256(key.encode()).hexdigest()[:12]


def file_sha256(p: Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()
