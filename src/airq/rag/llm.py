"""Клієнт до LLM-сервера з OpenAI-сумісним API (vLLM). Міряє затримку і токени."""

from __future__ import annotations

import os
import time
from dataclasses import dataclass


@dataclass
class Reply:
    text: str
    tokens_in: int
    tokens_out: int
    latency_s: float


class LLM:
    def __init__(self, base_url: str, model: str, temperature: float, max_tokens: int):
        from openai import OpenAI

        self.client = OpenAI(base_url=base_url, api_key=os.environ.get("LLM_API_KEY", "local"))
        self.model, self.temperature, self.max_tokens = model, temperature, max_tokens

    def complete(self, prompt: str, max_tokens: int | None = None) -> Reply:
        t0 = time.perf_counter()
        r = self.client.chat.completions.create(
            model=self.model,
            messages=[{"role": "user", "content": prompt}],
            temperature=self.temperature,
            max_tokens=max_tokens or self.max_tokens,
            seed=42,
        )
        dt = time.perf_counter() - t0
        u = r.usage
        # беремо токени так, як їх рахує сервер (usage), а не з тексту відповіді
        return Reply(r.choices[0].message.content or "", u.prompt_tokens, u.completion_tokens, dt)
