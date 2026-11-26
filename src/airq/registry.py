"""Операції з реєстром MLflow для ЛР4: показати аліаси, просунути версію, відкотити.

    uv run python -m airq.registry show
    uv run python -m airq.registry promote --from challenger --to champion
    uv run python -m airq.registry rollback            # champion на попередню версію
    uv run python -m airq.registry has-reference       # код виходу 0, якщо в champion є reference

Просування переносить лише аліас. Сервіс підхоплює нову версію після перезапуску
Deployment (kubectl rollout restart), образ при цьому не перезбирається.
"""

from __future__ import annotations

import argparse
import sys
from datetime import UTC, datetime

from mlflow.tracking import MlflowClient

MODEL_NAME = "airq-pm25-next-day"


def show(client: MlflowClient) -> None:
    rm = client.get_registered_model(MODEL_NAME)
    by_version: dict[str, list[str]] = {}
    for alias, v in (rm.aliases or {}).items():
        by_version.setdefault(str(v), []).append(alias)
    versions = client.search_model_versions(f"name='{MODEL_NAME}'")
    for mv in sorted(versions, key=lambda v: int(v.version)):
        print(
            f"v{mv.version}  run={mv.run_id[:8]}  data={mv.tags.get('data_version', '?')[:8]}"
            f"  git={mv.tags.get('git_commit', '?')[:7]}  aliases={by_version.get(mv.version, [])}"
        )


def promote(client: MlflowClient, src: str, dst: str, who: str) -> str:
    new = client.get_model_version_by_alias(MODEL_NAME, src)
    try:
        old = client.get_model_version_by_alias(MODEL_NAME, dst).version
    except Exception:  # noqa: BLE001 - аліаса ще немає
        old = None
    client.set_registered_model_alias(MODEL_NAME, dst, new.version)
    stamp = datetime.now(UTC).isoformat(timespec="seconds")
    client.set_model_version_tag(MODEL_NAME, new.version, f"promoted_to_{dst}", f"{stamp} by {who}")
    if old and old != new.version:
        client.set_model_version_tag(MODEL_NAME, new.version, f"previous_{dst}", old)
    print(f"{dst}: v{old} -> v{new.version} (затвердив {who})")
    return new.version


def rollback(client: MlflowClient, alias: str) -> str:
    cur = client.get_model_version_by_alias(MODEL_NAME, alias)
    prev = cur.tags.get(f"previous_{alias}")
    if not prev:
        sys.exit(f"у v{cur.version} немає тега previous_{alias}, відкочувати нікуди")
    client.set_registered_model_alias(MODEL_NAME, alias, prev)
    print(f"{alias}: v{cur.version} -> v{prev} (відкат)")
    return prev


def has_reference(client: MlflowClient, alias: str) -> bool:
    try:
        mv = client.get_model_version_by_alias(MODEL_NAME, alias)
    except Exception:  # noqa: BLE001
        return False
    files = {f.path for f in client.list_artifacts(mv.run_id, "reference")}
    return {"reference/train.csv.gz", "reference/test.csv.gz"} <= files


def main() -> None:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("show")
    p = sub.add_parser("promote")
    p.add_argument("--from", dest="src", default="challenger")
    p.add_argument("--to", dest="dst", default="champion")
    p.add_argument("--by", default="project owner")
    p = sub.add_parser("rollback")
    p.add_argument("--alias", default="champion")
    p = sub.add_parser("has-reference")
    p.add_argument("--alias", default="champion")
    a = ap.parse_args()
    client = MlflowClient()
    if a.cmd == "show":
        show(client)
    elif a.cmd == "promote":
        promote(client, a.src, a.dst, a.by)
    elif a.cmd == "rollback":
        rollback(client, a.alias)
    else:
        ok = has_reference(client, a.alias)
        print("reference є" if ok else "reference немає")
        sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
