from unittest.mock import MagicMock
import pytest

from src.load_databricks import load_gold_to_delta


def _make_spark_mock(is_empty: bool = False) -> MagicMock:
    spark = MagicMock()
    reader = spark.read.option.return_value.schema.return_value
    df = reader.csv.return_value
    df.isEmpty.return_value = is_empty
    return spark


def test_load_gold_to_delta_creates_table_and_merges():
    spark = _make_spark_mock(is_empty=False)
    volume_csv = "/Volumes/main/transit_reliability/lakehouse_data/gold/ingest_date=2026-12-05/daily_weather_transit_reliability.csv"
    target_table = "main.transit_reliability.daily_weather_transit_reliability"

    load_gold_to_delta(
        spark=spark,
        volume_csv_path=volume_csv,
        target_table=target_table,
    )

    spark.read.option.assert_called_once_with("header", "true")
    spark.read.option.return_value.schema.assert_called_once()
    spark.read.option.return_value.schema.return_value.csv.assert_called_once_with(volume_csv)

    df = spark.read.option.return_value.schema.return_value.csv.return_value
    df.createOrReplaceTempView.assert_called_once_with("staging_gold_reliability")

    sql_calls = [call.args[0] for call in spark.sql.call_args_list]
    assert len(sql_calls) == 2
    assert f"CREATE TABLE IF NOT EXISTS {target_table}" in sql_calls[0]
    assert "USING DELTA" in sql_calls[0]
    assert "CLUSTER BY (obs_date)" in sql_calls[0]
    assert f"MERGE INTO {target_table} AS target" in sql_calls[1]
    assert "ON target.obs_date = source.obs_date" in sql_calls[1]
    assert "WHEN MATCHED THEN UPDATE SET" in sql_calls[1]
    assert "WHEN NOT MATCHED THEN INSERT *" in sql_calls[1]


def test_load_gold_to_delta_empty_raises_before_sql():
    spark = _make_spark_mock(is_empty=True)

    with pytest.raises(ValueError, match="empty"):
        load_gold_to_delta(
            spark=spark,
            volume_csv_path="/Volumes/main/transit_reliability/lakehouse_data/gold/ingest_date=2026-12-05/daily_weather_transit_reliability.csv",
            target_table="main.transit_reliability.daily_weather_transit_reliability",
        )

    spark.sql.assert_not_called()
