"""Локальна модель ембедингів (CPU). Модель задається в configs/rag.yaml."""

from __future__ import annotations

from functools import lru_cache

import numpy as np


@lru_cache
def _model(backend: str, name: str):
    if backend == "sentence-transformers":
        from sentence_transformers import SentenceTransformer

        return SentenceTransformer(name, device="cpu")
    if backend == "wordllama":  # запасний варіант без завантаження ваг (ваги в pip-пакеті)
        from wordllama import WordLlama

        return WordLlama.load()
    raise ValueError(f"невідомий backend ембедингів: {backend}")


def embed(texts: list[str], cfg: dict, batch_size: int = 64) -> np.ndarray:
    e = cfg["embedding"]
    m = _model(e["backend"], e["model"])
    if e["backend"] == "sentence-transformers":
        v = m.encode(
            texts, batch_size=batch_size, normalize_embeddings=True, show_progress_bar=False
        )
    else:
        v = m.embed(texts, norm=True)
    v = np.asarray(v, dtype=np.float32)
    if v.shape[1] != e["dim"]:
        raise ValueError(f"розмір вектора {v.shape[1]} != embedding.dim {e['dim']} у конфігу")
    return v
