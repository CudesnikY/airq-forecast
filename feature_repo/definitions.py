"""Визначення Feast: сутність station і добове представлення ознак.

Офлайн-сторона читає таблицю ознак, яку заповнює задача Airflow `build_features`.
Рядок за добу D має event_timestamp = D + 1 00:00, коли він стає відомим.
"""

from datetime import timedelta

from feast import Entity, FeatureView, Field
from feast.infra.offline_stores.contrib.postgres_offline_store.postgres_source import (
    PostgreSQLSource,
)
from feast.types import Float64, String
from feast.value_type import ValueType

station = Entity(
    name="station",
    join_keys=["station"],
    value_type=ValueType.STRING,
    description="Станція моніторингу якості повітря",
)

station_daily_source = PostgreSQLSource(
    name="station_daily_v1",
    query="SELECT * FROM features.station_daily WHERE feature_version = 'v1'",
    timestamp_field="event_timestamp",
    created_timestamp_column="created_at",
)

FEATURES = [
    "pm25_mean", "pm25_max", "pm25_lag1", "pm25_mean_7d",
    "pm10_mean", "no2_mean", "so2_mean", "co_mean", "o3_mean",
    "temp_mean", "dewp_mean", "pres_mean", "wspm_mean", "rain_sum",
]  # fmt: skip

station_daily = FeatureView(
    name="station_daily",
    entities=[station],
    ttl=timedelta(days=2),
    schema=[Field(name="feature_version", dtype=String)]
    + [Field(name=f, dtype=Float64) for f in FEATURES],
    source=station_daily_source,
    online=True,
    tags={"feature_version": "v1", "owner": "airq"},
)
