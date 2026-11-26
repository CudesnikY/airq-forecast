"""Кроки ETL: функції над DataFrame, завантаження у сховище і перевірка якості.

Той самий transform використовують і пайплайн Airflow (по одній добі), і навчання
(увесь версіонований архів), тому вони не можуть розійтися.

Час у джерелі місцевий (UTC+8) і без часового поясу. Ми зберігаємо його так само,
і межі батча [start, end) порівнюються на тому самому годиннику.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

from airq.schema import (
    HOURS_PER_DAY,
    MAX_PM25_NULL_RATE,
    MEASUREMENTS,
    RANGES,
    RAW_COLUMNS,
    RENAME,
    STATIONS,
)

CLEAN_TABLE = "clean.hourly_measurements"


class DataValidationError(ValueError):
    """Кидається з validate() і quality_check(); задача Airflow падає."""


def read_raw(raw_dir: str | Path) -> pd.DataFrame:
    files = sorted(Path(raw_dir).glob("PRSA_Data_*.csv"))
    if not files:
        raise FileNotFoundError(f"немає файлів PRSA_Data_*.csv у {raw_dir}")
    df = pd.concat((pd.read_csv(f) for f in files), ignore_index=True)
    df["ts"] = pd.to_datetime(df[["year", "month", "day", "hour"]])
    return df


def extract(raw_dir: str | Path, start: datetime, end: datetime) -> pd.DataFrame:
    """Рядки сирого архіву, час яких потрапляє в [start, end)."""
    df = read_raw(raw_dir)
    mask = (df["ts"] >= pd.Timestamp(start)) & (df["ts"] < pd.Timestamp(end))
    return df.loc[mask].reset_index(drop=True)


def validate(df: pd.DataFrame, start: datetime, end: datetime) -> None:
    """Структурні перевірки батча: схема, станції, кількість рядків."""
    missing = [c for c in RAW_COLUMNS if c not in df.columns]
    if missing:
        raise DataValidationError(f"схема: бракує колонок {missing}")
    unknown = set(df["station"].unique()) - set(STATIONS)
    if unknown:
        raise DataValidationError(f"схема: невідомі станції {sorted(unknown)}")
    hours = int((pd.Timestamp(end) - pd.Timestamp(start)) / pd.Timedelta(hours=1))
    expected = hours * len(STATIONS)
    if len(df) != expected:
        raise DataValidationError(f"кількість рядків: {len(df)}, очікувалось {expected}")


def transform(df: pd.DataFrame) -> pd.DataFrame:
    """Сирі рядки -> рядки сховища: назви в snake_case, мітка часу, числові типи."""
    out = df.rename(columns=RENAME)[["station", "ts", *MEASUREMENTS, "wd"]].copy()
    for col in MEASUREMENTS:
        out[col] = pd.to_numeric(out[col], errors="coerce")
    return out.sort_values(["station", "ts"]).reset_index(drop=True)


def ensure_schema(engine: Engine) -> None:
    ddl = f"""
    CREATE SCHEMA IF NOT EXISTS clean;
    CREATE TABLE IF NOT EXISTS {CLEAN_TABLE} (
        station text NOT NULL,
        ts timestamp NOT NULL,
        pm25 double precision, pm10 double precision, so2 double precision,
        no2 double precision, co double precision, o3 double precision,
        temp double precision, pres double precision, dewp double precision,
        rain double precision, wspm double precision, wd text,
        batch_start timestamp NOT NULL,
        data_version text,
        loaded_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (station, ts)
    );
    """
    with engine.begin() as con:
        con.execute(text(ddl))


def load(engine: Engine, df: pd.DataFrame, start: datetime, end: datetime, data_version: str):
    """Ідемпотентне завантаження: видалити інтервал, потім вставити, в одній транзакції."""
    ensure_schema(engine)
    rows = df.assign(batch_start=pd.Timestamp(start), data_version=data_version)
    with engine.begin() as con:
        deleted = con.execute(
            text(f"DELETE FROM {CLEAN_TABLE} WHERE ts >= :s AND ts < :e"),
            {"s": start, "e": end},
        ).rowcount
        schema, table = CLEAN_TABLE.split(".")
        rows.to_sql(table, con, schema=schema, if_exists="append", index=False)
    return {"deleted": deleted, "inserted": len(rows)}


@dataclass
class QualityReport:
    rows: int
    expected_rows: int
    duplicates: int
    pm25_null_rate: float
    out_of_range: dict[str, int]

    @property
    def problems(self) -> list[str]:
        p = []
        if self.rows != self.expected_rows:
            p.append(f"кількість рядків {self.rows} != очікуваних {self.expected_rows}")
        if self.duplicates:
            p.append(f"{self.duplicates} дублікатів ключа (station, ts)")
        if self.pm25_null_rate > MAX_PM25_NULL_RATE:
            p.append(f"частка пропусків PM2.5 {self.pm25_null_rate:.2%} > {MAX_PM25_NULL_RATE:.0%}")
        for col, n in self.out_of_range.items():
            if n:
                p.append(f"{n} значень {col} поза межами {RANGES[col]}")
        return p


def quality_report(df: pd.DataFrame, start: datetime, end: datetime) -> QualityReport:
    hours = int((pd.Timestamp(end) - pd.Timestamp(start)) / pd.Timedelta(hours=1))
    out_of_range = {}
    for col, (lo, hi) in RANGES.items():
        v = df[col].dropna()
        out_of_range[col] = int(((v < lo) | (v > hi)).sum())
    return QualityReport(
        rows=len(df),
        expected_rows=hours * len(STATIONS),
        duplicates=int(df.duplicated(["station", "ts"]).sum()),
        pm25_null_rate=float(df["pm25"].isna().mean()) if len(df) else 1.0,
        out_of_range=out_of_range,
    )


def quality_check(engine: Engine, start: datetime, end: datetime) -> QualityReport:
    """Статистичні перевірки того, що реально потрапило у сховище за інтервал."""
    with engine.connect() as con:
        df = pd.read_sql(
            text(f"SELECT * FROM {CLEAN_TABLE} WHERE ts >= :s AND ts < :e"),
            con,
            params={"s": start, "e": end},
        )
    report = quality_report(df, start, end)
    if report.problems:
        raise DataValidationError("quality_check не пройдено: " + "; ".join(report.problems))
    return report


def expected_rows_per_day() -> int:
    return HOURS_PER_DAY * len(STATIONS)
