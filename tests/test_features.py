"""Ознаки за добу D не використовують нічого після D."""

import pandas as pd

from airq.features import build_features


def hourly(days: int = 10) -> pd.DataFrame:
    ts = pd.date_range("2016-03-01", periods=24 * days, freq="h")
    df = pd.DataFrame({"station": "Dongsi", "ts": ts})
    for c in ["pm25", "pm10", "so2", "no2", "co", "o3", "temp", "pres", "dewp", "rain", "wspm"]:
        df[c] = 1.0
    df["pm25"] = ts.day.astype(float)  # середнє PM2.5 за добу = число місяця
    return df


def test_no_future_leakage():
    f = build_features(hourly()).set_index("feature_date")
    d = pd.Timestamp("2016-03-08")
    assert f.loc[d, "pm25_mean"] == 8
    assert f.loc[d, "pm25_lag1"] == 7
    assert f.loc[d, "pm25_mean_7d"] == sum(range(2, 9)) / 7  # дні 2..8
    assert f.loc[d, "event_timestamp"] == pd.Timestamp("2016-03-09")


def test_changing_the_future_does_not_change_past_features():
    h = hourly()
    before = build_features(h).set_index("feature_date").loc["2016-03-05"]
    h.loc[h["ts"] >= "2016-03-06", "pm25"] = 999.0
    after = build_features(h).set_index("feature_date").loc["2016-03-05"]
    pd.testing.assert_series_equal(before, after)
