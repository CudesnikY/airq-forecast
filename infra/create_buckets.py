"""Створює бакети в S3-сумісному сховищі (SeaweedFS у compose), якщо їх ще немає."""

import os
import time

import boto3
from botocore.exceptions import BotoCoreError, ClientError

BUCKETS = ["airq-dvc", "mlflow"]
s3 = boto3.client("s3", endpoint_url=os.environ["S3_ENDPOINT"])

for _ in range(60):  # сховище піднімається кілька секунд
    try:
        existing = {b["Name"] for b in s3.list_buckets().get("Buckets", [])}
        break
    except (BotoCoreError, ClientError) as e:
        print(f"сховище ще не готове ({e.__class__.__name__}), чекаю...")
        time.sleep(2)
else:
    raise SystemExit("S3-сховище не відповіло за 2 хвилини")

for b in BUCKETS:
    if b not in existing:
        s3.create_bucket(Bucket=b)
        print(f"створено бакет {b}")
    else:
        print(f"бакет {b} вже є")
