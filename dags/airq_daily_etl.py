"""Щоденний ETL: одна календарна доба погодинних вимірювань за запуск.

Інтервал задано явно через CronDataIntervalTimetable("@daily"), тому запуски за розкладом
і backfill мають справжній добовий [data_interval_start, data_interval_end). Стандартний
cron-розклад Airflow 3 дав би start == end. Сам батч прив'язаний до logical date запуску
(див. _interval), що працює і для ручних запусків.
"""

from __future__ import annotations

import os
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.sdk import Param, dag, get_current_context, task
from airflow.timetables.interval import CronDataIntervalTimetable

PROJECT = Path(os.environ.get("AIRQ_PROJECT_DIR", Path(__file__).resolve().parents[1]))
STAGING = Path(os.environ.get("AIRQ_STAGING_DIR", "/tmp/airq-staging"))


def _interval():
    """Батч це календарна доба logical date запуску: [D 00:00, D+1 00:00).

    Для запусків за розкладом і backfill logical_date == data_interval_start. Для ручного
    запуску Airflow 3 бере data interval від моменту запуску, а не від введеної logical
    date, тому тут він не використовується.
    """
    ctx = get_current_context()
    anchor = ctx.get("logical_date") or ctx["data_interval_start"]
    # межі без часового поясу: час у джерелі місцевий і без зони
    start = anchor.replace(hour=0, minute=0, second=0, microsecond=0, tzinfo=None)
    end = start + timedelta(days=1)
    return start, end


def _engine():
    from sqlalchemy import create_engine

    return create_engine(os.environ["AIRQ_WAREHOUSE_URL"])


@dag(
    dag_id="airq_daily_etl",
    schedule=CronDataIntervalTimetable("@daily", timezone="UTC"),
    start_date=pendulum.datetime(2013, 3, 1, tz="UTC"),
    end_date=pendulum.datetime(2017, 3, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    params={"raw_dir": Param("", type="string", description="інший каталог сирих даних")},
    tags=["airq", "lab-2"],
)
def airq_daily_etl():
    @task
    def extract() -> str:
        from airq.etl import extract as do_extract

        ctx = get_current_context()
        start, end = _interval()
        raw_dir = ctx["params"]["raw_dir"] or os.environ.get(
            "AIRQ_RAW_DIR", str(PROJECT / "data" / "raw")
        )
        df = do_extract(raw_dir, start, end)
        out = STAGING / ctx["run_id"].replace(":", "_") / "extract.parquet"
        out.parent.mkdir(parents=True, exist_ok=True)
        df.to_parquet(out, index=False)
        print(f"extract: {len(df)} рядків за [{start}, {end}) з {raw_dir}")
        return str(out)

    @task
    def validate(path: str) -> str:
        import pandas as pd

        from airq.etl import validate as do_validate

        start, end = _interval()
        do_validate(pd.read_parquet(path), start, end)
        return path

    @task
    def transform(path: str) -> str:
        import pandas as pd

        from airq.etl import transform as do_transform

        out = Path(path).with_name("clean.parquet")
        do_transform(pd.read_parquet(path)).to_parquet(out, index=False)
        return str(out)

    @task
    def load(path: str) -> dict:
        import pandas as pd

        from airq.etl import load as do_load
        from airq.lineage import data_version

        start, end = _interval()
        dv = data_version(PROJECT / "data" / "raw.dvc")
        res = do_load(_engine(), pd.read_parquet(path), start, end, dv)
        print(f"load [{start}, {end}): видалено {res['deleted']}, вставлено {res['inserted']}")
        return res

    @task
    def quality_check(_: dict) -> dict:
        from airq.etl import quality_check as do_qc

        start, end = _interval()
        report = do_qc(_engine(), start, end)
        print(f"quality_check пройдено: {report}")
        return {"rows": report.rows, "pm25_null_rate": report.pm25_null_rate}

    @task
    def build_features(_: dict) -> int:
        from airq.features import build_and_load_day

        start, _end = _interval()
        n = build_and_load_day(_engine(), start.date())
        print(f"рядків ознак за {start.date()}: {n}")
        return n

    build_features(quality_check(load(transform(validate(extract())))))


airq_daily_etl()
