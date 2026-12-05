import argparse
import importlib
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


@dataclass(frozen=True)
class _FallbackField:
    name: str
    data_type: str
    nullable: bool = True


@dataclass(frozen=True)
class _FallbackSchema:
    fields: tuple[_FallbackField, ...]


def _build_gold_schema() -> Any:
    try:
        types_mod = importlib.import_module("pyspark.sql.types")
    except ModuleNotFoundError:
        return _FallbackSchema(
            fields=(
                _FallbackField("obs_date", "string", False),
                _FallbackField("joined_hours", "int", True),
                _FallbackField("valid_joined_hours", "int", True),
                _FallbackField("avg_temp_c", "double", True),
                _FallbackField("total_precip_mm", "double", True),
                _FallbackField("max_wind_kmh", "double", True),
                _FallbackField("avg_delay_min", "double", True),
                _FallbackField("avg_on_time_rate", "double", True),
                _FallbackField("total_delayed_trips", "int", True),
                _FallbackField("generated_at_utc", "string", True),
            )
        )

    return types_mod.StructType(
        [
            types_mod.StructField("obs_date", types_mod.StringType(), nullable=False),
            types_mod.StructField(
                "joined_hours", types_mod.IntegerType(), nullable=True
            ),
            types_mod.StructField(
                "valid_joined_hours", types_mod.IntegerType(), nullable=True
            ),
            types_mod.StructField("avg_temp_c", types_mod.DoubleType(), nullable=True),
            types_mod.StructField(
                "total_precip_mm", types_mod.DoubleType(), nullable=True
            ),
            types_mod.StructField(
                "max_wind_kmh", types_mod.DoubleType(), nullable=True
            ),
            types_mod.StructField(
                "avg_delay_min", types_mod.DoubleType(), nullable=True
            ),
            types_mod.StructField(
                "avg_on_time_rate", types_mod.DoubleType(), nullable=True
            ),
            types_mod.StructField(
                "total_delayed_trips", types_mod.IntegerType(), nullable=True
            ),
            types_mod.StructField(
                "generated_at_utc", types_mod.StringType(), nullable=True
            ),
        ]
    )


def load_gold_to_delta(
    spark: "SparkSession",
    volume_csv_path: str,
    target_table: str,
) -> None:
    gold_schema = _build_gold_schema()
    df = spark.read.option("header", "true").schema(gold_schema).csv(volume_csv_path)

    if df.isEmpty():
        raise ValueError(f"Gold CSV in Volume is empty: {volume_csv_path}")

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {target_table} (
            obs_date STRING NOT NULL,
            joined_hours INT,
            valid_joined_hours INT,
            avg_temp_c DOUBLE,
            total_precip_mm DOUBLE,
            max_wind_kmh DOUBLE,
            avg_delay_min DOUBLE,
            avg_on_time_rate DOUBLE,
            total_delayed_trips INT,
            generated_at_utc STRING
        )
        USING DELTA
        CLUSTER BY (obs_date)
        """
    )

    df.createOrReplaceTempView("staging_gold_reliability")

    spark.sql(
        f"""
        MERGE INTO {target_table} AS target
        USING staging_gold_reliability AS source
        ON target.obs_date = source.obs_date
        WHEN MATCHED THEN UPDATE SET
            target.joined_hours = source.joined_hours,
            target.valid_joined_hours = source.valid_joined_hours,
            target.avg_temp_c = source.avg_temp_c,
            target.total_precip_mm = source.total_precip_mm,
            target.max_wind_kmh = source.max_wind_kmh,
            target.avg_delay_min = source.avg_delay_min,
            target.avg_on_time_rate = source.avg_on_time_rate,
            target.total_delayed_trips = source.total_delayed_trips,
            target.generated_at_utc = source.generated_at_utc
        WHEN NOT MATCHED THEN INSERT *
        """
    )


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Upsert Gold reliability CSV from Unity Catalog Volume into a Delta table"
    )
    parser.add_argument(
        "--date", type=str, required=True, help="Partition date YYYY-MM-DD"
    )
    parser.add_argument(
        "--catalog", type=str, default="main", help="Unity Catalog name"
    )
    parser.add_argument(
        "--schema", type=str, default="transit_reliability", help="Schema name"
    )
    parser.add_argument(
        "--volume", type=str, default="lakehouse_data", help="UC Volume name"
    )
    args = parser.parse_args()

    sql_mod = importlib.import_module("pyspark.sql")
    spark = sql_mod.SparkSession.builder.appName(
        "TransitReliabilityGoldDeltaLoad"
    ).getOrCreate()

    volume_csv_path = (
        f"/Volumes/{args.catalog}/{args.schema}/{args.volume}"
        f"/gold/ingest_date={args.date}/daily_weather_transit_reliability.csv"
    )
    target_table = f"{args.catalog}.{args.schema}.daily_weather_transit_reliability"

    load_gold_to_delta(
        spark=spark,
        volume_csv_path=volume_csv_path,
        target_table=target_table,
    )
    print(f"Merged partition {args.date} from {volume_csv_path} into {target_table}")


if __name__ == "__main__":
    main()
