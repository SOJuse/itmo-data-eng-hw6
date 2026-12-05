"""Усложнение: те же таблицы напрямую из Spark SQL

Spark подключает каталог Iceberg JdbcCatalog к тому же файлу SQLite, который создал PyIceberg,
схемы таблиц каталога у них совместимы
Через SQL читаем все слои, метаданные (снапшоты, метки, партиции), версию hw3 по имени,
пересчитываем витрину чистым SQL и пишем таблицу из Spark, а потом читаем её обратно из PyIceberg
"""
import time

from lakehouse.env import CATALOG_NAME, GOLD, catalog, spark

C = CATALOG_NAME

STACKS_SQL = f"""
WITH vs AS (
    SELECT vacancy_id, salary_net, pos, skill
    FROM {C}.silver.frontend_vacancies
    LATERAL VIEW posexplode(skills) e AS pos, skill
),
all_stacks AS (
    SELECT 1 AS k, a.skill AS skill1, CAST(NULL AS STRING) AS skill2, CAST(NULL AS STRING) AS skill3,
           a.salary_net AS salary
    FROM vs a
    UNION ALL
    SELECT 2, a.skill, b.skill, NULL, a.salary_net
    FROM vs a JOIN vs b ON a.vacancy_id = b.vacancy_id AND a.pos < b.pos
    UNION ALL
    SELECT 3, a.skill, b.skill, c.skill, a.salary_net
    FROM vs a JOIN vs b ON a.vacancy_id = b.vacancy_id AND a.pos < b.pos
              JOIN vs c ON b.vacancy_id = c.vacancy_id AND b.pos < c.pos
)
SELECT k, concat_ws(' + ', skill1, skill2, skill3) AS stack, skill1, skill2, skill3,
       count(*) AS n_vacancies, count(salary) AS n_salary,
       CASE WHEN count(salary) >= 10 THEN percentile(salary, 0.5) END AS median_salary,
       10 AS min_n_rule
FROM all_stacks
GROUP BY k, skill1, skill2, skill3
"""


def show(ss, title, sql, n=40):
    print(f"\n## {title}\n{sql.strip()}")
    ss.sql(sql).show(n, truncate=False)


def main():
    t0 = time.perf_counter()
    ss = spark("dz6-spark-sql", iceberg_sql=True)

    show(ss, "namespaces", f"SHOW NAMESPACES IN {C}")
    for ns in ("bronze", "silver", "gold"):
        show(ss, f"tables in {ns}", f"SHOW TABLES IN {C}.{ns}")
    show(ss, "rows per layer", f"""
        SELECT 'bronze' AS layer, count(*) AS rows FROM {C}.bronze.vacancies
        UNION ALL SELECT 'silver', count(*) FROM {C}.silver.frontend_vacancies
        UNION ALL SELECT 'gold', count(*) FROM {C}.gold.skill_stacks""")
    show(ss, "silver partitions (metadata table)", f"""
        SELECT partition.published_month AS month_ordinal, record_count, file_count
        FROM {C}.silver.frontend_vacancies.partitions ORDER BY month_ordinal""")
    show(ss, "silver by month (data)", f"""
        SELECT date_format(published_at, 'yyyy-MM') AS month, count(*) AS vacancies,
               count(salary_net) AS with_salary, round(percentile(salary_net, 0.5)) AS median_net
        FROM {C}.silver.frontend_vacancies GROUP BY 1 ORDER BY 1""")
    show(ss, "gold snapshots", f"""
        SELECT committed_at, snapshot_id, parent_id, operation,
               summary['added-records'] AS added, summary['deleted-records'] AS deleted
        FROM {C}.gold.skill_stacks.snapshots ORDER BY committed_at""")
    show(ss, "gold refs", f"SELECT name, type, snapshot_id FROM {C}.gold.skill_stacks.refs ORDER BY name")
    show(ss, "medians per stack size: hw3 vs current (time travel by tag)", f"""
        SELECT v.k, v.stacks, v.median_hw3, c.median_current
        FROM (SELECT k, count(*) AS stacks, count(median_salary) AS median_hw3
              FROM {C}.gold.skill_stacks VERSION AS OF 'hw3' GROUP BY k) v
        JOIN (SELECT k, count(median_salary) AS median_current
              FROM {C}.gold.skill_stacks GROUP BY k) c USING (k)
        ORDER BY k""")
    show(ss, "top-10 pairs by count in both versions", f"""
        SELECT c.stack, c.n_vacancies, c.n_salary, round(h.median_salary) AS median_hw3,
               round(c.median_salary) AS median_current
        FROM {C}.gold.skill_stacks c
        JOIN {C}.gold.skill_stacks VERSION AS OF 'hw3' h USING (k, stack)
        WHERE c.k = 2 ORDER BY c.n_vacancies DESC, c.stack LIMIT 10""")

    print("\n## gold recomputed in pure Spark SQL from silver vs table written by PyIceberg")
    sql_gold = ss.sql(STACKS_SQL).cache()
    table_gold = ss.table(f"{C}.gold.skill_stacks")
    cols = ["k", "stack", "n_vacancies", "n_salary", "median_salary", "min_n_rule"]
    a, b = sql_gold.select(*cols), table_gold.select(*cols)
    print(f"sql stacks {a.count()}, table stacks {b.count()}, "
          f"sql minus table {a.exceptAll(b).count()}, table minus sql {b.exceptAll(a).count()}")

    print(f"\n## write from Spark SQL: {C}.gold.skill_stacks_sql (CTAS, Iceberg format v2)")
    ss.sql(f"DROP TABLE IF EXISTS {C}.gold.skill_stacks_sql PURGE")
    ss.sql(f"CREATE TABLE {C}.gold.skill_stacks_sql USING iceberg AS {STACKS_SQL}")
    show(ss, "snapshots of the Spark-written table",
         f"SELECT committed_at, snapshot_id, operation FROM {C}.gold.skill_stacks_sql.snapshots")
    ss.stop()

    t = catalog().load_table("gold.skill_stacks_sql")
    data = t.scan().to_arrow()
    print(f"\nPyIceberg reads gold.skill_stacks_sql: {data.num_rows} rows, location {t.location()}, "
          f"format v{t.format_version}")
    same = catalog().load_table(GOLD).scan().to_arrow()
    print(f"PyIceberg {GOLD}: {same.num_rows} rows")
    print(f"done in {time.perf_counter() - t0:.1f} s")


if __name__ == "__main__":
    main()
