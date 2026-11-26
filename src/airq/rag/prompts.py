"""Промпти лежать файлами в prompts/; у кожен запуск пишемо їх шлях і sha256."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass

from airq.rag.config import path


@dataclass(frozen=True)
class Prompt:
    file: str
    template: str

    @property
    def sha256(self) -> str:
        return hashlib.sha256(self.template.encode("utf-8")).hexdigest()

    def render(self, **kw) -> str:
        return self.template.format(**kw)


def load(rel: str) -> Prompt:
    return Prompt(rel, path(rel).read_text(encoding="utf-8"))
