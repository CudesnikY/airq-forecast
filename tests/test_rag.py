"""Нарізка, метрики пошуку і розбір оцінки судді (без бази і без LLM)."""

from airq.rag.corpus import chunk_pages
from airq.rag.metrics import hit_rate_and_mrr, is_relevant, key_fact_recall, parse_judge
from airq.rag.prompts import Prompt


def test_chunks_cover_text_and_track_pages():
    pages = ["a " * 300, "b " * 300, "c " * 300]  # по 600 символів
    chunks = chunk_pages("doc", pages, size=500, overlap=100)
    assert chunks[0].page_start == 1 and chunks[-1].page_end == 3
    assert all(len(c.text) <= 500 for c in chunks)
    assert any(c.page_start == 1 and c.page_end == 2 for c in chunks)  # фрагмент через межу
    assert [c.chunk_no for c in chunks] == list(range(len(chunks)))


def test_relevance_by_page_overlap():
    rel = [{"doc": "who", "pages": [19]}]
    assert is_relevant({"doc_id": "who", "page_start": 18, "page_end": 19}, rel)
    assert not is_relevant({"doc_id": "who", "page_start": 20, "page_end": 21}, rel)
    assert not is_relevant({"doc_id": "eu", "page_start": 19, "page_end": 19}, rel)


def test_hit_rate_and_mrr():
    hr, mrr = hit_rate_and_mrr([1, 3, None, 2], k=2)
    assert hr == 0.5 and mrr == (1 + 0 + 0 + 0.5) / 4


def test_key_facts_normalize_units_and_thousands():
    assert key_fact_recall("Low PNC is below 1 000 particles/cm³", ["1000"]) == 1.0
    assert key_fact_recall("The limit is 5 μg/m³ annual mean", ["5 µg/m"]) == 1.0
    assert key_fact_recall("I do not know", ["5 µg/m", "annual"]) == 0.0


def test_parse_judge():
    assert parse_judge('{"score": 2, "reason": "ok"}') == (2, "ok")
    assert parse_judge('Here: {"score": 1, "reason": "partly"} done')[0] == 1
    assert parse_judge("no json")[0] is None


def test_prompt_hash_changes_with_text():
    a, b = Prompt("p.md", "Q: {question}"), Prompt("p.md", "Question: {question}")
    assert a.sha256 != b.sha256 and a.render(question="x") == "Q: x"
