"""Індексація: корпус -> фрагменти -> ембединги -> pgvector. Друкує кількість документів.

uv run python -m airq.rag.ingest
"""

from __future__ import annotations

import time

from airq.rag import config, corpus, embed, index
from airq.rag.pipeline import expected_index_version


def main() -> None:
    cfg = config.load()
    t0 = time.perf_counter()
    docs, chunks = corpus.load_chunks(cfg)
    vectors = embed.embed([c.text for c in chunks], cfg)
    eng = index.engine()
    table, version = cfg["index"]["table"], expected_index_version(cfg)
    index.create(eng, table, cfg["embedding"]["dim"])
    index.insert(eng, table, chunks, vectors, version)
    st = index.stats(eng, table)
    per_doc = {d["id"]: sum(c.doc_id == d["id"] for c in chunks) for d in docs}
    print(f"документів: {st['documents']}")
    print(f"фрагментів: {st['chunks']} {per_doc}")
    print(f"index_version: {version} (chunk {cfg['chunk']}, {cfg['embedding']['model']})")
    print(f"час: {time.perf_counter() - t0:.1f} с")


if __name__ == "__main__":
    main()
