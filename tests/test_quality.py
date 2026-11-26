"""Правила якості спрацьовують на поганих даних і мовчать на добрих (без бази)."""

from datetime import datetime

import numpy as np
import pandas as pd
import pytest

from airq.etl import DataValidationError, quality_report, transform, validate
from airq.schema import RAW_COLUMNS, STATIONS

START, END = datetime(2016, 3, 5), datetime(2016, 3, 6)


def good_raw() -> pd.DataFrame:
    rows = []
    for s in STATIONS:
        for h in range(24):
            rows.append(
                {"No": 1, "year": 2016, "month": 3, "day": 5, "hour": h, "PM2.5": 50.0,
                 "PM10": 80.0, "SO2": 10.0, "NO2": 40.0, "CO": 900.0, "O3": 30.0,
                 "TEMP": 5.0, "PRES": 1020.0, "DEWP": -10.0, "RAIN": 0.0, "wd": "N",
                 "WSPM": 2.0, "station": s}
            )  # fmt: skip
    df = pd.DataFrame(rows, columns=RAW_COLUMNS)
    df["ts"] = pd.to_datetime(df[["year", "month", "day", "hour"]])
    return df


def test_good_batch_passes():
    raw = good_raw()
    validate(raw, START, END)
    assert quality_report(transform(raw), START, END).problems == []


def test_missing_rows_fail_validate():
    with pytest.raises(DataValidationError, match="кількість рядків"):
        validate(good_raw().iloc[:-5], START, END)


def test_schema_change_fails_validate():
    with pytest.raises(DataValidationError, match="схема"):
        validate(good_raw().drop(columns=["PM2.5"]), START, END)


def test_null_rate_is_caught():
    clean = transform(good_raw())
    clean.loc[clean.sample(frac=0.5, random_state=0).index, "pm25"] = np.nan
    assert any("пропусків" in p for p in quality_report(clean, START, END).problems)


def test_out_of_range_is_caught():
    clean = transform(good_raw())
    clean.loc[0, "pres"] = 500.0
    assert any("pres" in p for p in quality_report(clean, START, END).problems)


def test_duplicates_are_caught():
    clean = transform(good_raw())
    dup = pd.concat([clean, clean.head(1)])
    problems = quality_report(dup, START, END).problems
    assert any("дублікатів" in p for p in problems)
