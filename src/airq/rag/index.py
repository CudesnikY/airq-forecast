"""Векторний індекс у PostgreSQL + pgvector."""

from __future__ import annotations

import os

import numpy as np
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine


def engine() -> Engine:
    return create_engine(os.environ["AIRQ_WAREHOUSE_URL"])


def _vec(v: np.ndarray) -> str:
    return "[" + ",".join(f"{x:.6f}" for x in v) + "]"


def create(eng: Engine, table: str, dim: int) -> None:
    schema = table.split(".")[0]
    with eng.begin() as con:
        con.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
        con.execute(text(f"CREATE SCHEMA IF NOT EXISTS {schema}"))
        con.execute(text(f"DROP TABLE IF EXISTS {table}"))
        con.execute(
            text(f"""
            CREATE TABLE {table} (
                id text PRIMARY KEY,
                doc_id text NOT NULL,
                chunk_no int NOT NULL,
                page_start int NOT NULL,
                page_end int NOT NULL,
                text text NOT NULL,
                embedding vector({dim}) NOT NULL,
                index_version text NOT NULL
            )""")
        )


def insert(eng: Engine, table: str, chunks, vectors: np.ndarray, version: str) -> None:
    rows = [
        {
            "id": c.id, "doc_id": c.doc_id, "chunk_no": c.chunk_no, "ps": c.page_start,
            "pe": c.page_end, "text": c.text, "emb": _vec(v), "ver": version,
        }
        for c, v in zip(chunks, vectors, strict=True)
    ]  # fmt: skip
    with eng.begin() as con:
        con.execute(
            text(
                f"INSERT INTO {table} (id, doc_id, chunk_no, page_start, page_end, text, "
                f"embedding, index_version) VALUES (:id, :doc_id, :chunk_no, :ps, :pe, :text, "
                f"CAST(:emb AS vector), :ver)"
            ),
            rows,
        )


def stats(eng: Engine, table: str) -> dict:
    with eng.connect() as con:
        r = con.execute(
            text(
                f"SELECT count(DISTINCT doc_id), count(*), min(index_version), "
                f"max(index_version) FROM {table}"
            )
        ).one()
    return {"documents": r[0], "chunks": r[1], "index_version": r[2], "mixed": r[2] != r[3]}


def search(eng: Engine, table: str, query_vec: np.ndarray, k: int) -> list[dict]:
    """Косинусна близькість; повертає k найближчих фрагментів."""
    with eng.connect() as con:
        rows = con.execute(
            text(
                f"SELECT id, doc_id, page_start, page_end, text, "
                f"1 - (embedding <=> CAST(:q AS vector)) AS score "
                f"FROM {table} ORDER BY embedding <=> CAST(:q AS vector) LIMIT :k"
            ),
            {"q": _vec(query_vec), "k": k},
        ).mappings()
        return [dict(r) for r in rows]
