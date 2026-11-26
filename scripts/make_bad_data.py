"""Пошкоджена копія сирого архіву, щоб перевірити, що quality_check зупиняє пайплайн.

    uv run python scripts/make_bad_data.py --day 2016-03-06 --out data/bad

У вказану добу стирає 60 % значень PM2.5 і ставить PM10 поза допустимий діапазон.
Схема і кількість рядків лишаються правильними, тож `validate` проходить, а
`quality_check` має впасти.
"""

import argparse
from pathlib import Path

import numpy as np
import pandas as pd

ap = argparse.ArgumentParser()
ap.add_argument("--raw", default="data/raw")
ap.add_argument("--out", default="data/bad")
ap.add_argument("--day", default="2016-03-06")
a = ap.parse_args()

day = pd.Timestamp(a.day)
rng = np.random.default_rng(0)
Path(a.out).mkdir(parents=True, exist_ok=True)
for f in sorted(Path(a.raw).glob("PRSA_Data_*.csv")):
    df = pd.read_csv(f)
    ts = pd.to_datetime(df[["year", "month", "day", "hour"]])
    on_day = ts.dt.normalize() == day
    idx = df.index[on_day]
    df.loc[rng.choice(idx, size=int(0.6 * len(idx)), replace=False), "PM2.5"] = np.nan
    df.loc[idx[:2], "PM10"] = 5000.0
    df.to_csv(Path(a.out) / f.name, index=False)
print(f"пошкоджену копію за {day.date()} записано в {a.out}")
