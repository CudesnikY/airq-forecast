"""Корпус: перевірка файлів, витяг тексту з PDF по сторінках, нарізка на фрагменти."""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass

import yaml

from airq.rag.config import file_sha256, path


@dataclass
class Chunk:
    id: str  # "<doc_id>:<номер фрагмента>"
    doc_id: str
    chunk_no: int
    page_start: int
    page_end: int
    text: str


def manifest(cfg: dict) -> list[dict]:
    return yaml.safe_load(path(cfg["corpus"]["manifest"]).read_text(encoding="utf-8"))["documents"]


def verify(cfg: dict) -> list[dict]:
    """Файли на місці і їх sha256 збігається з маніфестом."""
    docs = manifest(cfg)
    for d in docs:
        f = path(cfg["corpus"]["dir"]) / d["file"]
        if not f.exists():
            raise FileNotFoundError(f"немає {f}; виконайте make corpus")
        got = file_sha256(f)
        if got != d["sha256"]:
            raise ValueError(f"sha256 {d['file']}: {got} != {d['sha256']}")
    return docs


def clean(text: str) -> str:
    text = text.replace("­", "")  # м'які переноси
    text = re.sub(r"-\n(?=[a-z])", "", text)  # перенос слова в кінці рядка
    return re.sub(r"\s+", " ", text).strip()


def pdf_pages(file) -> list[str]:
    from pypdf import PdfReader

    logging.getLogger("pypdf").setLevel(logging.ERROR)
    return [clean(p.extract_text() or "") for p in PdfReader(str(file)).pages]


def chunk_pages(doc_id: str, pages: list[str], size: int, overlap: int) -> list[Chunk]:
    """Ковзне вікно по тексту документа, межі по пробілах; пам'ятаємо сторінки кожного фрагмента."""
    text, starts = "", []
    for p in pages:
        starts.append(len(text))
        text += p + " "
    page_of = lambda pos: max(i for i, s in enumerate(starts) if s <= pos) + 1  # noqa: E731

    chunks, pos, n = [], 0, 0
    while pos < len(text):
        end = min(pos + size, len(text))
        if end < len(text):
            cut = text.rfind(" ", pos + size // 2, end)
            end = cut if cut > 0 else end
        piece = text[pos:end].strip()
        if piece:
            chunks.append(
                Chunk(f"{doc_id}:{n:04d}", doc_id, n, page_of(pos), page_of(end - 1), piece)
            )
            n += 1
        if end >= len(text):
            break
        nxt = end - overlap
        sp = text.find(" ", nxt)
        pos = sp + 1 if 0 < sp < end else nxt
    return chunks


def load_chunks(cfg: dict) -> tuple[list[dict], list[Chunk]]:
    docs = verify(cfg)
    chunks: list[Chunk] = []
    for d in docs:
        pages = pdf_pages(path(cfg["corpus"]["dir"]) / d["file"])
        chunks += chunk_pages(d["id"], pages, cfg["chunk"]["size"], cfg["chunk"]["overlap"])
    return docs, chunks
