"""Наповнення порожнього remote DVC (свіжий MinIO після `make up`) сирими даними.

Remote це локальний MinIO, тому на новій машині він порожній. Скрипт завантажує 12 файлів
станцій з публічного дзеркала архіву UCI, звіряє кожен з data/raw.md5 (лежить у git),
відтворює кеш DVC і робить push. Після цього звичайний `make data` (dvc pull) працює.
Якщо хоч одна контрольна сума не збігається, скрипт зупиняється: це була б не та версія
даних, що записана в data/raw.dvc.

    uv run python scripts/seed_remote.py
"""

import hashlib
import subprocess
import sys
import urllib.request
from pathlib import Path

MIRROR = "https://raw.githubusercontent.com/sofiaalban/MP2beijing/main/PRSA_Data_20130301-20170228/"
ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"


def main() -> None:
    expected = {}
    for line in (DATA / "raw.md5").read_text().split("\n"):
        if line.strip():
            md5, rel = line.split()
            expected[rel] = md5
    (DATA / "raw").mkdir(exist_ok=True)
    for rel, md5 in expected.items():
        path = DATA / rel
        if not path.exists():
            print(f"завантаження {path.name}")
            urllib.request.urlretrieve(MIRROR + path.name, path)
        got = hashlib.md5(path.read_bytes()).hexdigest()
        if got != md5:
            sys.exit(f"контрольна сума не збігається для {rel}: {got} != {md5}")
    print("усі 12 файлів збігаються з data/raw.md5")
    # ті самі байти -> той самий хеш каталогу, що в data/raw.dvc; заповнюємо кеш і push
    subprocess.run(
        [sys.executable, "-m", "dvc", "commit", "-f", "data/raw.dvc"], cwd=ROOT, check=True
    )
    subprocess.run([sys.executable, "-m", "dvc", "push", "data/raw"], cwd=ROOT, check=True)
    subprocess.run(["git", "diff", "--exit-code", "data/raw.dvc"], cwd=ROOT, check=True)
    print("remote наповнено; data/raw.dvc не змінився")


if __name__ == "__main__":
    main()
