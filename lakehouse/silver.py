"""Silver: вакансии варианта с типами, списком навыков и зарплатой «на руки», партиции по месяцу"""
import json
import time
from datetime import date

import pyarrow as pa
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import MonthTransform
from pyiceberg.types import (
    BooleanType, DateType, DoubleType, ListType, LongType, NestedField, StringType,
)
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lakehouse.env import BRONZE, RESULTS, SILVER, catalog, iceberg_parquet_files, recreate, spark
from lakehouse.variant import is_variant, parse_skills

# правила зарплаты из ДЗ3, чтобы витрина сверялась с ним один к одному
NDFL_KEEP = 0.87
SALARY_MIN, SALARY_MAX = 15_000, 1_000_000
KNOWN_CURRENCIES = ["RUR", "USD", "EUR", "KZT", "BYR", "UZS", "KGS"]

SCHEMA = Schema(
    NestedField(1, "vacancy_id", LongType(), required=False),
    NestedField(2, "published_at", DateType(), required=False),
    NestedField(3, "snapshot_date", DateType(), required=False),
    NestedField(4, "source", StringType(), required=False),
    NestedField(5, "status", StringType(), required=False),
    NestedField(6, "area", StringType(), required=False),
    NestedField(7, "employer_id", LongType(), required=False),
    NestedField(8, "employer_name", StringType(), required=False),
    NestedField(9, "name", StringType(), required=False),
    NestedField(10, "role", StringType(), required=False),
    NestedField(11, "experience", StringType(), required=False),
    NestedField(12, "schedule", StringType(), required=False),
    NestedField(13, "employment", StringType(), required=False),
    NestedField(14, "salary_from", DoubleType(), required=False),
    NestedField(15, "salary_to", DoubleType(), required=False),
    NestedField(16, "currency", StringType(), required=False),
    NestedField(17, "gross", BooleanType(), required=False),
    NestedField(18, "salary_net", DoubleType(), required=False),
    NestedField(19, "key_skills_raw", StringType(), required=False),
    NestedField(20, "skills", ListType(21, StringType(), element_required=False), required=False),
    NestedField(22, "url", StringType(), required=False),
    NestedField(23, "description", StringType(), required=False),
)
PARTITION = PartitionSpec(
    PartitionField(source_id=2, field_id=1000, transform=MonthTransform(), name="published_month")
)


class DataQualityError(Exception):
    pass


def blank_to_null(c):
    return F.when(F.trim(F.col(c)) == "", None).otherwise(F.col(c))


def typed(bronze: DataFrame) -> DataFrame:
    s = {c: blank_to_null(c) for c in bronze.columns}
    f, t = s["salary_from"].cast("double"), s["salary_to"].cast("double")
    mid = F.when(f.isNotNull() & t.isNotNull(), (f + t) / 2).otherwise(F.coalesce(f, t))
    gross = s["gross"] == "true"
    net = mid * F.when(gross, NDFL_KEEP).otherwise(1.0)
    return bronze.select(
        s["vacancy_id"].cast("long").alias("vacancy_id"),
        F.to_date(s["published_at"], "yyyy-MM-dd").alias("published_at"),
        F.to_date(s["snapshot_date"], "yyyy-MM-dd").alias("snapshot_date"),
        s["source"].alias("source"), s["status"].alias("status"), s["area"].alias("area"),
        s["employer_id"].cast("long").alias("employer_id"),
        s["employer_name"].alias("employer_name"), s["name"].alias("name"), s["role"].alias("role"),
        s["experience"].alias("experience"), s["schedule"].alias("schedule"),
        s["employment"].alias("employment"),
        f.alias("salary_from"), t.alias("salary_to"), s["currency"].alias("currency"),
        F.when(s["gross"].isNull(), None).otherwise(gross).alias("gross"),
        # «на руки» считаем только для рублей: курсов на дату вакансии в датасете нет
        F.when(s["currency"] == "RUR", net).alias("salary_net"),
        F.col("key_skills").alias("key_skills_raw"),
        parse_skills(F.col("key_skills")).alias("skills"),
        s["url"].alias("url"), s["description"].alias("description"),
    )


def quality(df: DataFrame, today: date, export_end: date) -> tuple[DataFrame, list[dict]]:
    """Проверки качества: что ловим и что делаем с найденным

    Строгие проверки останавливают пайплайн: дальше считать нельзя
    Мягкие исправляют или отбрасывают строки и пишут, сколько их было
    """
    report = []

    def note(name, why, bad, action):
        report.append({"check": name, "why": why, "bad_rows": int(bad), "action": action})
        print(f"[{'OK ' if bad == 0 else 'FIX'}] {name}: {bad} - {action}")

    # 1) обязательные поля: без id не связать строку с источником, без названия не определить вариант,
    # без даты публикации строка не попадёт ни в одну партицию
    # ловим битые строки CSV и сдвиг колонок
    missing = F.col("vacancy_id").isNull() | F.col("name").isNull() | F.col("published_at").isNull()
    note("обязательные поля", "vacancy_id, name и published_at заполнены и разобрались в типы",
         df.filter(missing).count(), "строка отбрасывается")
    df = df.filter(~missing)

    # 2) уникальность vacancy_id: дубль вакансии дважды посчитает все её навыки, пары и тройки
    # и сдвинет медиану, это ошибка загрузки, а не данных, поэтому пайплайн падает
    dup = df.count() - df.select("vacancy_id").distinct().count()
    note("уникальность vacancy_id", "одна вакансия - одна строка", dup, "пайплайн падает")
    if dup:
        raise DataQualityError(f"{dup} дублей vacancy_id")

    # 3) дата публикации не из будущего: не позже конца выгрузки и не позже дня запуска
    # ловим перепутанные поля дат и сломанные форматы, которые дали бы пустые или чужие партиции
    # сравнивать со snapshot_date своей же строки нельзя: это день, когда сборщик впервые увидел
    # вакансию, а published_at hh обновляет при повторной публикации, поэтому published_at позже
    # snapshot_date на 1-22 дня - норма, а не ошибка (печатаем, сколько таких)
    republished = df.filter(F.col("published_at") > F.col("snapshot_date")).count()
    print(f"[INFO] published_at > snapshot_date (повторная публикация): {republished}")
    future = (F.col("published_at") > F.lit(export_end)) | (F.col("published_at") > F.lit(today))
    note("дата публикации не из будущего", f"published_at <= конца выгрузки {export_end} и <= даты запуска",
         df.filter(future).count(), "строка отбрасывается")
    df = df.filter(~future)

    # 4) валюта зарплаты из известного списка: неизвестный код - мусор в поле или сдвиг колонок
    # на зарплату не влияет, salary_net и так считается только для RUR, поэтому только считаем
    unknown = F.col("currency").isNotNull() & ~F.col("currency").isin(KNOWN_CURRENCIES)
    note("валюта из справочника", f"currency in {KNOWN_CURRENCIES}",
         df.filter(unknown).count(), "только подсчёт, salary_net есть только у RUR")

    # 5) вилка не перевёрнута, salary_from <= salary_to: перевёрнутая вилка - опечатка работодателя,
    # середина у неё всё равно разумная, поэтому только считаем
    flipped = F.col("salary_from") > F.col("salary_to")
    note("вилка salary_from <= salary_to", "границы не перепутаны",
         df.filter(flipped).count(), "только подсчёт, середина вилки остаётся")

    # 6) зарплата на руки в разумных пределах: ниже 15 тыс - почасовая ставка или опечатка,
    # выше 1 млн - годовая сумма или лишний ноль
    # границы те же, что в ДЗ3, иначе сверка разойдётся
    out = F.col("salary_net").isNotNull() & ~F.col("salary_net").between(SALARY_MIN, SALARY_MAX)
    note("зарплата 15 тыс - 1 млн на руки", f"{SALARY_MIN} <= salary_net <= {SALARY_MAX}",
         df.filter(out).count(), "зарплата обнуляется, вакансия остаётся для частот")
    df = df.withColumn("salary_net", F.when(out, None).otherwise(F.col("salary_net")))

    # 7) навыки разобраны правильно: в списке нет пустых строк, ';', пробелов по краям и двойных,
    # заглавных букв и повторов
    # ловим ошибку разбора, после которой 'React' и 'react ' стали бы разными навыками и раздробили частоты
    bad_skill = F.exists("skills", lambda s: (s == "") | s.contains(";") | (s != F.trim(s))
                         | s.contains("  ") | (s != F.lower(s)))
    bad_list = bad_skill | (F.size(F.array_distinct("skills")) != F.size("skills"))
    bad = df.filter(bad_list).count()
    note("разбор навыков", "непустые, без ';', без лишних пробелов, в нижнем регистре, без повторов",
         bad, "пайплайн падает")
    if bad:
        raise DataQualityError(f"{bad} вакансий с неверно разобранными навыками")

    # 8) навыки не потерялись: в исходной строке есть что-то кроме ';' и пробелов, а список пустой -
    # значит, разбор что-то выбросил, строка из одних разделителей законно даёт пустой список
    lost = F.col("key_skills_raw").rlike(r"[^;\s]") & (F.size("skills") == 0)
    n_lost = df.filter(lost).count()
    note("навыки не потеряны", "непустая key_skills даёт непустой список", n_lost, "пайплайн падает")
    if n_lost:
        raise DataQualityError(f"{n_lost} вакансий потеряли навыки при разборе")

    return df, report


def main():
    t0 = time.perf_counter()
    cat = catalog()
    bronze_table = cat.load_table(BRONZE)
    files = iceberg_parquet_files(bronze_table)
    print(f"bronze snapshot {bronze_table.current_snapshot().snapshot_id}, {len(files)} parquet files")

    ss = spark("dz6-silver")
    bronze = ss.read.parquet(*files)
    print(f"bronze rows: {bronze.count()}")

    variant = bronze.filter(is_variant(F.col("role"), F.col("name")))
    df = typed(variant).cache()
    print(f"variant rows: {df.count()}")

    # конец выгрузки - последний snapshot_date по всем ИТ-вакансиям, а не только по варианту
    dates = bronze.select(F.to_date("published_at", "yyyy-MM-dd").alias("p"),
                          F.to_date("snapshot_date", "yyyy-MM-dd").alias("s"))
    export_end = dates.select(F.max("s")).first()[0]
    print(f"export window ends {export_end}")
    later = dates.filter(F.col("p") > F.col("s")).select(
        F.count("*").alias("rows"), F.min(F.datediff("p", "s")).alias("min_days"),
        F.max(F.datediff("p", "s")).alias("max_days"), F.max("p").alias("max_published")).first()
    print(f"all IT vacancies with published_at > snapshot_date: {later['rows']}, "
          f"{later['min_days']}-{later['max_days']} days later, latest published_at {later['max_published']}")
    df, report = quality(df, date.today(), export_end)
    df = df.select(*[f.name for f in SCHEMA.fields]).orderBy("published_at", "vacancy_id")

    rows = df.count()
    with_skills = df.filter(F.size("skills") > 0).count()
    with_salary = df.filter(F.col("salary_net").isNotNull()).count()
    print(f"silver rows: {rows}, with skills: {with_skills}, with salary (RUR, net): {with_salary}")
    print("rows by month:")
    df.groupBy(F.date_format("published_at", "yyyy-MM").alias("month")).count().orderBy("month").show(30)

    arrow_schema = pa.schema(
        [pa.field(f.name, t) for f, t in zip(SCHEMA.fields, [
            pa.int64(), pa.date32(), pa.date32(), pa.string(), pa.string(), pa.string(), pa.int64(),
            pa.string(), pa.string(), pa.string(), pa.string(), pa.string(), pa.string(),
            pa.float64(), pa.float64(), pa.string(), pa.bool_(), pa.float64(), pa.string(),
            pa.list_(pa.string()), pa.string(), pa.string(),
        ])]
    )
    data = pa.Table.from_pandas(df.toPandas(), schema=arrow_schema, preserve_index=False)

    table = recreate(cat, SILVER, SCHEMA, partition_spec=PARTITION)
    table.append(data)
    table = cat.load_table(SILVER)
    print(f"{SILVER}: spec {table.spec()}")
    parts = table.inspect.partitions().to_pandas()
    parts["published_month"] = parts["partition"].map(lambda p: p["published_month"])
    print(parts[["published_month", "record_count", "file_count"]].to_string(index=False))

    RESULTS.mkdir(exist_ok=True)
    out = {"rows": rows, "with_skills": with_skills, "with_salary": with_salary, "checks": report}
    (RESULTS / "silver_quality.json").write_text(json.dumps(out, ensure_ascii=False, indent=2), "utf-8")
    print(f"done in {time.perf_counter() - t0:.1f} s")


if __name__ == "__main__":
    main()
