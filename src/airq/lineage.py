"""Ідентифікатори, що прив'язують модель до конкретних даних і коду."""

from __future__ import annotations

import subprocess
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]


def data_version(dvc_file: str | Path = ROOT / "data" / "raw.dvc") -> str:
    """Хеш DVC каталогу сирих даних, як він записаний у data/raw.dvc."""
    meta = yaml.safe_load(Path(dvc_file).read_text())
    return meta["outs"][0]["md5"]


def git_commit(root: str | Path = ROOT) -> str:
    return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip()


def git_is_dirty(root: str | Path = ROOT) -> bool:
    out = subprocess.check_output(
        ["git", "status", "--porcelain", "--untracked-files=no"], cwd=root, text=True
    )
    return bool(out.strip())
