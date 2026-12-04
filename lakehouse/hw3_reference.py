"""Эталон ДЗ3: отбор варианта, навыки и зарплата - SQL из dz3/hhmr/duck.py и dz3/hhmr/analysis.py

В ДЗ3 CSV лежал в RustFS, здесь DuckDB читает его с диска
Частоты считаются как skills_k1 / pairs_k2 / triples_k3, медианы - как med1 / med2 / med3,
только одной таблицей на размер стека, чтобы сверять витрину Spark построчно
"""
import time

import duckdb

from lakehouse.env import CSV_PATH, RESULTS

VARIANT_SQL = r"""
CREATE TABLE fe AS
SELECT vacancy_id, name, area, key_skills, salary_from, salary_to, currency, gross, experience, schedule
FROM read_csv('{csv}', header = true, all_varchar = true)
WHERE role = 'Программист, разработчик'
  AND (regexp_matches(lower(name), 'front[ \t\-–_]*end|фронт[ \t\-–]*[еэ]нд')
       OR (regexp_matches(lower(name), 'react|vue|angular')
           AND NOT regexp_matches(lower(name),
               'native|mobile|мобильн|\bios\b|android|flutter|swift|kotlin'
               || '|full[ \t\-–_]*stack|фул+[ \t\-–]*стек'
               || '|back[ \t\-–_]*end|б[эе]к[ \t\-–]*[еэ]нд|node|nest'
               || '|python|django|php|laravel|symfony|\.net|\bnet\b|[cс]#|\bjava\b|golang|\bgo\b|ruby|rails|spring|1с|bitrix|битрикс')));

CREATE TABLE vs AS
SELECT DISTINCT vacancy_id, skill
FROM (
    SELECT vacancy_id, lower(trim(regexp_replace(s, '[ \t\n\r\f\v]+', ' ', 'g'))) AS skill
    FROM fe, unnest(string_split(key_skills, ';')) AS t(s)
)
WHERE skill <> '';

CREATE TABLE sal AS
SELECT vacancy_id, area, salary
FROM (
    SELECT vacancy_id, area, currency,
           (CASE WHEN f IS NOT NULL AND t IS NOT NULL THEN (f + t) / 2 ELSE coalesce(f, t) END)
           * (CASE WHEN gross = 'true' THEN 0.87 ELSE 1 END) AS salary
    FROM (SELECT *, TRY_CAST(salary_from AS DOUBLE) AS f, TRY_CAST(salary_to AS DOUBLE) AS t FROM fe)
)
WHERE currency = 'RUR' AND salary BETWEEN 15000 AND 1000000;
"""

# частоты (как skills_k1 / pairs_k2 / triples_k3) и медианы (как med1 / med2 / med3) одной таблицей
STACKS_SQL = {
    1: """
        SELECT a.skill AS skill1, NULL AS skill2, NULL AS skill3,
               count(*) AS n_vacancies, count(s.salary) AS n_salary, median(s.salary) AS median_all
        FROM vs a LEFT JOIN sal s USING (vacancy_id) GROUP BY ALL""",
    2: """
        SELECT a.skill AS skill1, b.skill AS skill2, NULL AS skill3,
               count(*) AS n_vacancies, count(s.salary) AS n_salary, median(s.salary) AS median_all
        FROM vs a JOIN vs b ON a.vacancy_id = b.vacancy_id AND a.skill < b.skill
        LEFT JOIN sal s ON s.vacancy_id = a.vacancy_id GROUP BY ALL""",
    3: """
        SELECT a.skill AS skill1, b.skill AS skill2, c.skill AS skill3,
               count(*) AS n_vacancies, count(s.salary) AS n_salary, median(s.salary) AS median_all
        FROM vs a
        JOIN vs b ON a.vacancy_id = b.vacancy_id AND a.skill < b.skill
        JOIN vs c ON b.vacancy_id = c.vacancy_id AND b.skill < c.skill
        LEFT JOIN sal s ON s.vacancy_id = a.vacancy_id GROUP BY ALL""",
}


def main():
    t0 = time.perf_counter()
    con = duckdb.connect()
    con.sql(VARIANT_SQL.format(csv=CSV_PATH))
    n_fe = con.sql("SELECT count(*) FROM fe").fetchall()[0][0]
    n_sk = con.sql("SELECT count(DISTINCT vacancy_id) FROM vs").fetchall()[0][0]
    n_sal = con.sql("SELECT count(*) FROM sal").fetchall()[0][0]
    print(f"duckdb {duckdb.__version__}: variant vacancies {n_fe}, with skills {n_sk}, "
          f"with salary (RUR, net, 15k-1M) {n_sal}")

    out = RESULTS / "hw3_reference"
    out.mkdir(parents=True, exist_ok=True)
    for k, sql in STACKS_SQL.items():
        con.sql(f"CREATE TABLE s{k} AS {sql}")
        rows, total = con.sql(f"SELECT count(*), sum(n_vacancies) FROM s{k}").fetchall()[0]
        con.sql(f"COPY (SELECT * FROM s{k} ORDER BY n_vacancies DESC, skill1, skill2, skill3) "
                f"TO '{out}/stacks_k{k}.csv' (HEADER)")
        print(f"k={k}: {rows} stacks, sum n = {total}")
        top = con.sql(f"""SELECT concat_ws(' + ', skill1, skill2, skill3) AS stack, n_vacancies, n_salary,
                                 CASE WHEN n_salary >= 30 THEN round(median_all) END AS median_n30
                          FROM s{k} ORDER BY n_vacancies DESC, stack LIMIT 10""")
        print(top.df().to_string(index=False))
    print(f"done in {time.perf_counter() - t0:.1f} s")


if __name__ == "__main__":
    main()
