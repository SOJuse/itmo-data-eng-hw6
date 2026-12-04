"""Gold: витрина стеков навыков (1, 2, 3 навыка одной вакансии) - число вакансий и медиана зарплаты

Медиана выводится, только если зарплата указана хотя бы в min_n вакансиях стека (правило версии)
"""
import time

import pyarrow as pa
from pyiceberg.schema import Schema
from pyiceberg.types import DoubleType, IntegerType, LongType, NestedField, StringType
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.env import GOLD, SILVER, iceberg_parquet_files

SCHEMA = Schema(
    NestedField(1, "k", IntegerType(), required=False),
    NestedField(2, "stack", StringType(), required=False),
    NestedField(3, "skill1", StringType(), required=False),
    NestedField(4, "skill2", StringType(), required=False),
    NestedField(5, "skill3", StringType(), required=False),
    NestedField(6, "n_vacancies", LongType(), required=False),
    NestedField(7, "n_salary", LongType(), required=False),
    NestedField(8, "median_salary", DoubleType(), required=False),
    NestedField(9, "min_n_rule", IntegerType(), required=False),
)
ARROW_SCHEMA = pa.schema([
    ("k", pa.int32()), ("stack", pa.string()), ("skill1", pa.string()), ("skill2", pa.string()),
    ("skill3", pa.string()), ("n_vacancies", pa.int64()), ("n_salary", pa.int64()),
    ("median_salary", pa.float64()), ("min_n_rule", pa.int32()),
])


def load_silver(ss: SparkSession, cat) -> DataFrame:
    return ss.read.parquet(*iceberg_parquet_files(cat.load_table(SILVER)))


def stacks(silver: DataFrame, min_n: int) -> DataFrame:
    """Стеки строятся из отсортированного списка навыков, поэтому a < b < c и каждый стек один раз"""
    vs = silver.select("vacancy_id", "salary_net", F.posexplode("skills").alias("pos", "skill"))
    a, b, c = vs.alias("a"), vs.alias("b"), vs.alias("c")
    one = a.select(F.lit(1).alias("k"), F.col("a.skill").alias("skill1"),
                   F.lit(None).cast("string").alias("skill2"), F.lit(None).cast("string").alias("skill3"),
                   F.col("a.salary_net").alias("salary"))
    two = a.join(b, (F.col("a.vacancy_id") == F.col("b.vacancy_id")) & (F.col("a.pos") < F.col("b.pos"))) \
        .select(F.lit(2).alias("k"), F.col("a.skill").alias("skill1"), F.col("b.skill").alias("skill2"),
                F.lit(None).cast("string").alias("skill3"), F.col("a.salary_net").alias("salary"))
    three = a.join(b, (F.col("a.vacancy_id") == F.col("b.vacancy_id")) & (F.col("a.pos") < F.col("b.pos"))) \
        .join(c, (F.col("b.vacancy_id") == F.col("c.vacancy_id")) & (F.col("b.pos") < F.col("c.pos"))) \
        .select(F.lit(3).alias("k"), F.col("a.skill").alias("skill1"), F.col("b.skill").alias("skill2"),
                F.col("c.skill").alias("skill3"), F.col("a.salary_net").alias("salary"))

    agg = one.unionByName(two).unionByName(three) \
        .groupBy("k", "skill1", "skill2", "skill3") \
        .agg(F.count("*").alias("n_vacancies"),
             F.count("salary").alias("n_salary"),
             # точная медиана с интерполяцией, как median() в DuckDB из ДЗ3; percentile_approx дал бы
             # приближённое значение и сверка не сошлась бы
             F.percentile("salary", 0.5).alias("median_all"))
    return agg.select(
        F.col("k").cast("int"),
        F.concat_ws(" + ", "skill1", "skill2", "skill3").alias("stack"),
        "skill1", "skill2", "skill3", "n_vacancies", "n_salary",
        F.when(F.col("n_salary") >= min_n, F.col("median_all")).alias("median_salary"),
        F.lit(min_n).cast("int").alias("min_n_rule"),
    )


def to_arrow(df: DataFrame) -> pa.Table:
    pdf = df.orderBy("k", F.desc("n_vacancies"), "stack").toPandas()
    return pa.Table.from_pandas(pdf, schema=ARROW_SCHEMA, preserve_index=False)


def summary(df: DataFrame) -> None:
    df.groupBy("k").agg(F.count("*").alias("stacks"), F.sum("n_vacancies").alias("sum_n"),
                        F.count("median_salary").alias("with_median")).orderBy("k").show()


def build(ss: SparkSession, cat, min_n: int) -> tuple[DataFrame, pa.Table]:
    t0 = time.perf_counter()
    df = stacks(load_silver(ss, cat), min_n).cache()
    print(f"gold rule min_n={min_n}: {df.count()} stacks in {time.perf_counter() - t0:.1f} s")
    summary(df)
    return df, to_arrow(df)
