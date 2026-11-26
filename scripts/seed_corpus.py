"""Наповнення порожнього remote DVC документами корпусу (свіжий MinIO після `make up`).

Документи публічні. Скрипт бере PDF з указаної теки (--from) або завантажує з офіційних
адрес, звіряє sha256 з corpus/manifest.yaml, відтворює кеш DVC і робить push. Якщо
сума не збігається (видавець перегенерував файл), скрипт зупиняється.

    uv run python scripts/seed_corpus.py --from ~/Downloads
"""

import argparse
import hashlib
import shutil
import subprocess
import sys
import urllib.request
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "corpus" / "raw"
# прямі посилання на PDF (у маніфесті сторінки документів)
DIRECT = {
    "who_aqg_2021.pdf": "https://iris.who.int/bitstream/handle/10665/345329/9789240034228-eng.pdf",
    "eu_directive_2024_2881.pdf": "https://eur-lex.europa.eu/legal-content/EN/TXT/PDF/?uri=OJ:L_202402881",
    "epa_aqi_tad_2026.pdf": "https://document.airnow.gov/technical-assistance-document-for-the-reporting-of-daily-air-quailty.pdf",
}
# як файли називаються після завантаження з сайтів
ORIGINAL_NAMES = {
    "who_aqg_2021.pdf": ["9789240034228-eng.pdf"],
    "eu_directive_2024_2881.pdf": ["OJ_L_202402881_EN_TXT.pdf"],
    "epa_aqi_tad_2026.pdf": [
        "technical-assistance-document-for-the-reporting-of-daily-air-quailty.pdf"
    ],
}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--from", dest="src", help="тека з уже завантаженими PDF")
    a = ap.parse_args()
    docs = yaml.safe_load((ROOT / "corpus" / "manifest.yaml").read_text("utf-8"))["documents"]
    RAW.mkdir(parents=True, exist_ok=True)
    for d in docs:
        dst = RAW / d["file"]
        if not dst.exists() and a.src:
            for name in [d["file"], *ORIGINAL_NAMES.get(d["file"], [])]:
                cand = Path(a.src).expanduser() / name
                if cand.exists():
                    shutil.copyfile(cand, dst)
                    print(f"скопійовано {cand.name} -> {dst.name}")
                    break
        if not dst.exists():
            print(f"завантаження {d['file']}")
            urllib.request.urlretrieve(DIRECT[d["file"]], dst)
        got = hashlib.sha256(dst.read_bytes()).hexdigest()
        if got != d["sha256"]:
            sys.exit(f"sha256 не збігається для {d['file']}: {got} != {d['sha256']}")
    print(f"усі {len(docs)} документи збігаються з corpus/manifest.yaml")
    subprocess.run(
        [sys.executable, "-m", "dvc", "commit", "-f", "corpus/raw.dvc"], cwd=ROOT, check=True
    )
    subprocess.run([sys.executable, "-m", "dvc", "push", "corpus/raw"], cwd=ROOT, check=True)
    print("remote наповнено")


if __name__ == "__main__":
    main()
