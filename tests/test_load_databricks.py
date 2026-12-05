import importlib
import sys
from types import ModuleType
from typing import Any


class FakeDataFrame:
    def __init__(self, rows: list[dict[str, Any]] | None = None) -> None:
        self._rows = rows if rows is not None else [{"obs_date": "2026-12-05"}]
        self.options: dict[str, str] = {}
        self.source_path: str | None = None
        self.temp_view_name: str | None = None

    def option(self, key: str, value: str) -> "FakeDataFrame":
        self.options[key] = value
        return self

    def csv(self, path: str) -> "FakeDataFrame":
        self.source_path = path
        return self

    def isEmpty(self) -> bool:
        return len(self._rows) == 0

    def count(self) -> int:
        return len(self._rows)

    def createOrReplaceTempView(self, name: str) -> None:
        self.temp_view_name = name


class FakeDataFrameReader:
    def __init__(self, spark: "FakeSpark") -> None:
        self._spark = spark
        self._schema: Any = None

    def option(self, key: str, value: str) -> "FakeDataFrameReader":
        return self

    def schema(self, schema: Any) -> "FakeDataFrameReader":
        self._schema = schema
        return self

    def csv(self, path: str) -> FakeDataFrame:
        df = FakeDataFrame()
        df.source_path = path
        self._spark.read_paths.append(path)
        return df


class FakeSpark:
    def __init__(self) -> None:
        self.sql_calls: list[tuple[str, tuple[Any, ...], dict[str, Any]]] = []
        self.read_paths: list[str] = []
        self.read = FakeDataFrameReader(self)

    def sql(self, query: str, *args: Any, **kwargs: Any) -> FakeDataFrame:
        self.sql_calls.append((query, args, kwargs))
        return FakeDataFrame()


class DummyType:
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.args = args
        self.kwargs = kwargs


def _load_module_with_fake_spark(monkeypatch) -> tuple[ModuleType, FakeSpark]:
    fake_spark = FakeSpark()

    pyspark_mod = ModuleType("pyspark")
    pyspark_sql_mod = ModuleType("pyspark.sql")
    pyspark_sql_types_mod = ModuleType("pyspark.sql.types")

    for type_name in [
        "StructType",
        "StructField",
        "StringType",
        "IntegerType",
        "LongType",
        "DoubleType",
        "FloatType",
        "DateType",
        "TimestampType",
        "BooleanType",
        "DecimalType",
    ]:
        setattr(pyspark_sql_types_mod, type_name, DummyType)

    class DummySparkSession:
        class Builder:
            def appName(self, name: str) -> "DummySparkSession.Builder":
                return self

            def getOrCreate(self) -> FakeSpark:
                return fake_spark

        builder = Builder()

    pyspark_sql_mod.SparkSession = DummySparkSession  # type: ignore[attr-defined]
    pyspark_sql_mod.types = pyspark_sql_types_mod  # type: ignore[attr-defined]
    pyspark_mod.sql = pyspark_sql_mod  # type: ignore[attr-defined]

    monkeypatch.setitem(sys.modules, "pyspark", pyspark_mod)
    monkeypatch.setitem(sys.modules, "pyspark.sql", pyspark_sql_mod)
    monkeypatch.setitem(sys.modules, "pyspark.sql.types", pyspark_sql_types_mod)

    if "src.load_databricks" in sys.modules:
        del sys.modules["src.load_databricks"]

    mod = importlib.import_module("src.load_databricks")
    return mod, fake_spark


def test_module_imports_cleanly_with_mocked_spark(monkeypatch) -> None:
    mod, _ = _load_module_with_fake_spark(monkeypatch)
    assert mod is not None


def test_entrypoint_builds_expected_volume_path_and_sql(monkeypatch) -> None:
    mod, fake_spark = _load_module_with_fake_spark(monkeypatch)

    argv = [
        "load_databricks.py",
        "--date",
        "2026-12-05",
        "--catalog",
        "workspace",
        "--schema",
        "transit_reliability",
        "--volume",
        "lakehouse_data",
    ]
    monkeypatch.setattr(sys, "argv", argv)

    entrypoint = getattr(mod, "main", None) or getattr(mod, "run", None)
    if entrypoint is None:
        importlib.reload(mod)
    else:
        entrypoint()

    expected_path = (
        "/Volumes/workspace/transit_reliability/lakehouse_data/"
        "gold/ingest_date=2026-12-05/daily_weather_transit_reliability.csv"
    )
    assert fake_spark.read_paths == [expected_path]

    assert fake_spark.sql_calls, (
        "Expected SQL statements for Delta table creation and merge"
    )
    all_blobs: list[str] = []
    for query, args, kwargs in fake_spark.sql_calls:
        all_blobs.append(query)
        all_blobs.extend(str(a) for a in args)
        all_blobs.extend(str(v) for v in kwargs.values())

    normalized = " ".join(" ".join(all_blobs).split()).lower()
    assert "daily_weather_transit_reliability" in normalized
    assert "using delta" in normalized
    assert "cluster by (obs_date)" in normalized
    assert "merge into" in normalized
