"""Відтворення зареєстрованої моделі за її тегами походження і порівняння метрики.

    uv run python -m airq.reproduce --alias champion

Кроки: взяти data_version і git_commit з версії моделі; розгорнути цей коміт у
тимчасовому git worktree; зробити там `dvc pull` і перевірити, що хеш даних дорівнює
data_version; перенавчити на цьому коді й даних (без реєстрації); порівняти test MAE
з початковим запуском. Код виходу 1, якщо різниця більша за допуск.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

from mlflow.tracking import MlflowClient

from airq.lineage import ROOT, data_version
from airq.train import MODEL_NAME

TOLERANCE_MAE = 0.01  # мкг/м³; навчання детерміноване (фіксований seed), очікуємо ~0


def sh(cmd: list[str], cwd: Path, env: dict | None = None) -> None:
    print("$", " ".join(cmd))
    subprocess.run(cmd, cwd=cwd, check=True, env=env)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--model", default=MODEL_NAME)
    ap.add_argument("--alias", default="champion")
    ap.add_argument("--tolerance", type=float, default=TOLERANCE_MAE)
    a = ap.parse_args()

    client = MlflowClient()
    mv = client.get_model_version_by_alias(a.model, a.alias)
    want_data, want_commit = mv.tags["data_version"], mv.tags["git_commit"]
    original = client.get_run(mv.run_id).data.metrics["test_mae"]
    print(f"{a.model}@{a.alias} = v{mv.version}, запуск {mv.run_id}")
    print(
        f"  data_version {want_data}\n  git_commit   {want_commit}\n  test_mae     {original:.4f}"
    )

    with tempfile.TemporaryDirectory(prefix="airq-repro-") as tmp:
        wt = Path(tmp) / "src"
        sh(["git", "worktree", "add", "--detach", str(wt), want_commit], cwd=ROOT)
        try:
            sh([sys.executable, "-m", "dvc", "pull", "data/raw"], cwd=wt)
            got_data = data_version(wt / "data" / "raw.dvc")
            if got_data != want_data:
                sys.exit(f"версія даних не збігається: {got_data} != {want_data}")
            out = Path(tmp) / "result.json"
            env = {
                **os.environ,
                "PYTHONPATH": str(wt / "src"),
                "AIRQ_RAW_DIR": str(wt / "data/raw"),
            }
            sh(
                [
                    sys.executable, "-m", "airq.train", "--no-register",
                    "--experiment", "airq-reproductions",
                    "--tag", f"reproduces={a.model}/v{mv.version}",
                    "--output-json", str(out),
                ],
                cwd=wt,
                env=env,
            )  # fmt: skip
            res = json.loads(out.read_text())
        finally:
            sh(["git", "worktree", "remove", "--force", str(wt)], cwd=ROOT)

    diff = abs(res["test_mae"] - original)
    ok = diff <= a.tolerance
    new = res["test_mae"]
    print(f"\nпочатковий test_mae {original:.4f}, відтворений {new:.4f}, |різниця| {diff:.6f}")
    verdict = "OK" if ok else "НЕ ПРОЙДЕНО"
    print(f"запуск відтворення {res['model_run']}: {verdict}, допуск {a.tolerance}")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
