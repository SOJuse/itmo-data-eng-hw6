"""Пути, каталог PyIceberg и локальная Spark-сессия"""
import os
from pathlib import Path

from pyiceberg.catalog.sql import SqlCatalog

CATALOG_NAME = "lake"
WAREHOUSE = Path(os.environ.get("WAREHOUSE", "warehouse")).resolve()
CSV_PATH = Path(os.environ.get("CSV_PATH", "data/it_vacancies_2024.csv"))
CATALOG_DB = WAREHOUSE / "catalog.db"
RESULTS = Path("results")

BRONZE = "bronze.vacancies"
SILVER = "silver.frontend_vacancies"
GOLD = "gold.skill_stacks"


def catalog() -> SqlCatalog:
    WAREHOUSE.mkdir(parents=True, exist_ok=True)
    cat = SqlCatalog(
        CATALOG_NAME,
        uri=f"sqlite:///{CATALOG_DB}",
        warehouse=WAREHOUSE.as_uri(),
    )
    for ns in ("bronze", "silver", "gold"):
        cat.create_namespace_if_not_exists(ns)
    return cat


def spark(app: str, iceberg_sql: bool = False):
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName(app)
        .master("local[*]")
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "4g"))
        .config("spark.sql.session.timeZone", "Europe/Moscow")
        .config("spark.sql.shuffle.partitions", "24")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if iceberg_sql:
        jars = "/opt/jars/iceberg-spark-runtime.jar,/opt/jars/sqlite-jdbc.jar"
        builder = (
            builder.config("spark.jars", jars)
            .config("spark.sql.extensions",
                    "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config(f"spark.sql.catalog.{CATALOG_NAME}", "org.apache.iceberg.spark.SparkCatalog")
            .config(f"spark.sql.catalog.{CATALOG_NAME}.catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog")
            .config(f"spark.sql.catalog.{CATALOG_NAME}.uri", f"jdbc:sqlite:{CATALOG_DB}")
            .config(f"spark.sql.catalog.{CATALOG_NAME}.warehouse", WAREHOUSE.as_uri())
        )
    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("WARN")
    return session


def iceberg_parquet_files(table) -> list[str]:
    """Файлы данных текущего снапшота: PyIceberg выдаёт план, Spark читает Parquet

    Таблицы только дописываются или перезаписываются целиком, delete-файлов нет,
    поэтому чтения списка data-файлов достаточно
    """
    tasks = list(table.scan().plan_files())
    if any(task.delete_files for task in tasks):
        raise RuntimeError("есть delete-файлы, одного чтения Parquet мало")
    return [task.file.file_path for task in tasks]


def recreate(cat, name: str, schema, **kwargs):
    """Перезапуск пайплайна начинает слой заново, а не копит лишние снапшоты"""
    if cat.table_exists(name):
        cat.purge_table(name)
    return cat.create_table(name, schema=schema, **kwargs)
