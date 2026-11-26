"""Добові ознаки станцій. Один рядок на (station, feature_date D), описує добу D.

Кожна ознака використовує лише дані до кінця D, тому рядок стає чинним у момент
event_timestamp = D + 1 00:00 (коли доба D закривається). Мітка для рядка це
середнє PM2.5 за D + 1, і тут вона не зберігається.
"""

from __future__ import annotations

from datetime import date, timedelta

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

FEATURE_VERSION = "v1"
FEATURE_TABLE = "features.station_daily"

FEATURE_COLUMNS = [
    "pm25_mean",
    "pm25_max",
    "pm25_lag1",
    "pm25_mean_7d",
    "pm10_mean",
    "no2_mean",
    "so2_mean",
    "co_mean",
    "o3_mean",
    "temp_mean",
    "dewp_mean",
    "pres_mean",
    "wspm_mean",
    "rain_sum",
]
# Вхід моделі: код станції, календар цільової доби і ознаки доби D.
# Тут, а не в train.py, бо цей самий порядок колонок потрібен сервісу (ЛР4).
MODEL_INPUT_COLUMNS = ["station_code", "month", "day_of_week", *FEATURE_COLUMNS]
# Під час використання беруться із запиту (з дати прогнозу), у таблиці не зберігаються.
REQUEST_COLUMNS = ["station", "month", "day_of_week"]
LOOKBACK_DAYS = 7


def daily_aggregates(hourly: pd.DataFrame) -> pd.DataFrame:
    """Погодинні очищені рядки -> один рядок на станцію і календарну добу."""
    h = hourly.assign(feature_date=hourly["ts"].dt.normalize())
    g = h.groupby(["station", "feature_date"])
    daily = g.agg(
        pm25_mean=("pm25", "mean"),
        pm25_max=("pm25", "max"),
        pm10_mean=("pm10", "mean"),
        no2_mean=("no2", "mean"),
        so2_mean=("so2", "mean"),
        co_mean=("co", "mean"),
        o3_mean=("o3", "mean"),
        temp_mean=("temp", "mean"),
        dewp_mean=("dewp", "mean"),
        pres_mean=("pres", "mean"),
        wspm_mean=("wspm", "mean"),
        rain_sum=("rain", "sum"),
        n_hours=("ts", "count"),
    ).reset_index()
    return daily


def add_window_features(daily: pd.DataFrame) -> pd.DataFrame:
    """Лаги і ковзні ознаки по кожній станції на повному добовому календарі."""
    out = []
    for station, d in daily.groupby("station", sort=True):
        d = d.set_index("feature_date").sort_index()
        full = pd.date_range(d.index.min(), d.index.max(), freq="D")
        d = d.reindex(full)
        d.index.name = "feature_date"
        d["station"] = station
        d["pm25_lag1"] = d["pm25_mean"].shift(1)
        d["pm25_mean_7d"] = d["pm25_mean"].rolling(LOOKBACK_DAYS, min_periods=4).mean()
        out.append(d.reset_index())
    res = pd.concat(out, ignore_index=True)
    res["event_timestamp"] = res["feature_date"] + pd.Timedelta(days=1)
    res["feature_version"] = FEATURE_VERSION
    return res[["station", "feature_date", "event_timestamp", "feature_version", *FEATURE_COLUMNS]]


def build_features(hourly: pd.DataFrame) -> pd.DataFrame:
    return add_window_features(daily_aggregates(hourly))


def add_request_features(df: pd.DataFrame) -> pd.DataFrame:
    """Календар цільової доби D + 1 (відомий із запиту)."""
    target_day = df["feature_date"] + pd.Timedelta(days=1)
    return df.assign(month=target_day.dt.month, day_of_week=target_day.dt.dayofweek)


def ensure_schema(engine: Engine) -> None:
    cols = ",\n        ".join(f"{c} double precision" for c in FEATURE_COLUMNS)
    ddl = f"""
    CREATE SCHEMA IF NOT EXISTS features;
    CREATE TABLE IF NOT EXISTS {FEATURE_TABLE} (
        station text NOT NULL,
        feature_date date NOT NULL,
        event_timestamp timestamp NOT NULL,
        feature_version text NOT NULL,
        {cols},
        created_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (station, feature_date, feature_version)
    );
    """
    with engine.begin() as con:
        con.execute(text(ddl))


def build_and_load_day(engine: Engine, day: date) -> int:
    """Задача пайплайна: ознаки за `day` з очищених рядків сховища за останній тиждень."""
    from airq.etl import CLEAN_TABLE

    ensure_schema(engine)
    start = pd.Timestamp(day) - pd.Timedelta(days=LOOKBACK_DAYS - 1)
    end = pd.Timestamp(day) + pd.Timedelta(days=1)
    with engine.connect() as con:
        hourly = pd.read_sql(
            text(f"SELECT * FROM {CLEAN_TABLE} WHERE ts >= :s AND ts < :e"),
            con,
            params={"s": start.to_pydatetime(), "e": end.to_pydatetime()},
        )
    feats = build_features(hourly)
    feats = feats[feats["feature_date"] == pd.Timestamp(day)]
    with engine.begin() as con:
        con.execute(
            text(f"DELETE FROM {FEATURE_TABLE} WHERE feature_date = :d AND feature_version = :v"),
            {"d": day, "v": FEATURE_VERSION},
        )
        schema, table = FEATURE_TABLE.split(".")
        feats.to_sql(table, con, schema=schema, if_exists="append", index=False)
    return len(feats)


def previous_day(d: date) -> date:
    return d - timedelta(days=1)
