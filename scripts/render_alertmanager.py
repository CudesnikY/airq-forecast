"""Збирає конфіг Alertmanager. Токен бота в конфіг не пишеться: Alertmanager читає його з файлу
(bot_token_file), який монтується з того самого Secret. chat_id береться зі змінної оточення.

    TELEGRAM_CHAT_ID=... python scripts/render_alertmanager.py --out alertmanager.yml

Без TELEGRAM_CHAT_ID сповіщення про дрейф ідуть лише в alert-hook (перенавчання), а скрипт
попереджає, що людський канал не налаштований.
"""

from __future__ import annotations

import argparse
import os
import sys

import yaml

HOOK_URL = os.environ.get("ALERT_HOOK_URL", "http://alert-hook:8080/alertmanager")
TOKEN_FILE = "/etc/alertmanager/secrets/telegram_token"

MESSAGE = (
    '{{ if eq .Status "firing" }}🔴{{ else }}✅ минуло:{{ end }} '
    "<b>{{ .CommonLabels.alertname }}</b>\n"
    "{{ range .Alerts }}<b>{{ .Annotations.summary }}</b>\n"
    "{{ .Annotations.description }}\n"
    'початок: {{ .StartsAt.Format "2006-01-02 15:04:05 MST" }}\n'
    "{{ end }}"
)


def telegram(chat_id: int) -> dict:
    return {
        "bot_token_file": TOKEN_FILE,
        "chat_id": chat_id,
        "parse_mode": "HTML",
        "send_resolved": True,
        "message": MESSAGE,
    }


def render(chat_id: str | None) -> dict:
    human = [telegram(int(chat_id))] if chat_id else []
    oncall = {"name": "oncall-ml"}
    if human:
        oncall["telegram_configs"] = human
    drift = {
        "name": "drift",
        # webhook запускає перенавчання; людина отримує те саме сповіщення в Telegram
        "webhook_configs": [{"url": HOOK_URL, "send_resolved": False}],
    }
    if human:
        drift["telegram_configs"] = human
    return {
        "route": {
            "receiver": "oncall-ml",
            "group_by": ["alertname", "feature"],
            "group_wait": "10s",
            "group_interval": "1m",
            "repeat_interval": "4h",
            "routes": [{"matchers": ['alertname="AirqInputDrift"'], "receiver": "drift"}],
        },
        "receivers": [oncall, drift],
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", help="файл (UTF-8); без нього друкує в stdout")
    a = ap.parse_args()
    chat_id = os.environ.get("TELEGRAM_CHAT_ID", "").strip() or None
    if not chat_id:
        print("УВАГА: TELEGRAM_CHAT_ID не задано, людський канал вимкнено", file=sys.stderr)
    text = yaml.safe_dump(render(chat_id), allow_unicode=True, sort_keys=False, width=200)
    if a.out:
        with open(a.out, "w", encoding="utf-8", newline="\n") as f:
            f.write(text)
    else:
        sys.stdout.write(text)


if __name__ == "__main__":
    main()
