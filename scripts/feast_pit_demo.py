"""Перевірка point-in-time коректності офлайн-сховища Feast.

Мітка часу 2016-03-05 12:00 лежить між двома рядками ознак станції:
  feature_date 2016-03-04 (event_timestamp 2016-03-05 00:00) і
  feature_date 2016-03-05 (event_timestamp 2016-03-06 00:00).
Опівдні 05.03 ця доба ще не закінчилась, тому Feast має повернути попередній рядок.

    uv run python scripts/feast_pit_demo.py
"""

import pandas as pd
from feast import FeatureStore
from sqlalchemy import create_engine, text

from airq.lineage import ROOT

STATION = "Dongsi"
ASK_AT = pd.Timestamp("2016-03-05 12:00", tz="UTC")
FEATURES = ["station_daily:pm25_mean", "station_daily:pm25_mean_7d", "station_daily:temp_mean"]


def main() -> None:
    import os

    engine = create_engine(os.environ["AIRQ_WAREHOUSE_URL"])
    with engine.connect() as con:
        rows = pd.read_sql(
            text(
                "SELECT station, feature_date, event_timestamp, pm25_mean, pm25_mean_7d, temp_mean "
                "FROM features.station_daily WHERE station = :s "
                "AND feature_date BETWEEN '2016-03-04' AND '2016-03-05' ORDER BY feature_date"
            ),
            con,
            params={"s": STATION},
        )
    print("Рядки ознак в офлайн-таблиці:")
    print(rows.to_string(index=False))

    store = FeatureStore(repo_path=str(ROOT / "feature_repo"))
    entity_df = pd.DataFrame({"station": [STATION], "event_timestamp": [ASK_AT]})
    got = store.get_historical_features(entity_df=entity_df, features=FEATURES).to_df()
    print(f"\nFeast get_historical_features на момент {ASK_AT}:")
    print(got.to_string(index=False))

    earlier = rows.iloc[0]
    assert abs(got.loc[0, "pm25_mean"] - earlier["pm25_mean"]) < 1e-9, "не той рядок"
    print(f"\nOK: повернуто рядок за {earlier['feature_date']} (попередній), а не наступний.")


if __name__ == "__main__":
    main()
