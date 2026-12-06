# ДЗ6 - Lakehouse на Apache Iceberg и PySpark, вариант 8 (Frontend)

Ларкин Григорий, ИИИ-3-ИнжДан-1-5 (на портале 5-15)

Отчёт: `report/DZ6_Larkin.pdf` (исходник `report/DZ6_Larkin.html`, PDF собирается через Edge: `uv run --no-project python report/build.py report/DZ6_Larkin.html`)
Каталог и таблицы silver и gold: `archive/lakehouse_silver_gold.zip`
Журналы прогона 06.12.2026: `logs/`, сверка с ДЗ3 и качество данных: `results/`

## Запуск

Нужен Docker и CSV вакансий `it_vacancies_2024.csv` (ссылка в чате курса): положить его в `./data/` или указать папку в `DATA_DIR`, compose монтирует её в контейнер как `/data`

```bash
bash scripts/run_all.sh                                # CSV в ./data/it_vacancies_2024.csv
DATA_DIR=/путь/к/папке/с/csv bash scripts/run_all.sh  # или из другой папки
```

Скрипт собирает образ, пересоздаёт `warehouse/` и по очереди запускает шаги, около 2 минут

По шагам, внутри контейнера

```bash
docker compose run --rm spark python -m lakehouse.bronze         # CSV -> bronze.vacancies, всё строкой
docker compose run --rm spark python -m lakehouse.silver         # вариант, типы, навыки, зарплата, проверки -> silver
docker compose run --rm spark python -m lakehouse.hw3_reference  # эталон ДЗ3 в DuckDB -> results/hw3_reference/
docker compose run --rm spark python -m lakehouse.gold_v1        # витрина, медиана от 30, метка hw3
docker compose run --rm spark python -m lakehouse.reconcile      # сверка hw3 с ДЗ3 по всем стекам
docker compose run --rm spark python -m lakehouse.gold_v2        # медиана от 10, перезапись, снапшоты, сравнение
docker compose run --rm spark python -m lakehouse.sql_spark      # усложнение: те же таблицы из Spark SQL
docker compose run --rm spark python -m lakehouse.archive        # архив каталога и таблиц silver и gold
```

Архив распаковывать в корень репозитория: пути в метаданных - `/work/warehouse/...`, а compose монтирует репозиторий в `/work`

## Что где

| файл | что делает |
|---|---|
| `lakehouse/env.py` | каталог PyIceberg на SQLite, Spark-сессия, чтение таблицы в Spark по плану PyIceberg |
| `lakehouse/bronze.py` | PyArrow читает CSV со всеми колонками-строками, PyIceberg пишет Parquet |
| `lakehouse/variant.py` | правила варианта и разбор навыков для Spark, те же, что в ДЗ3 |
| `lakehouse/silver.py` | типы, зарплата на руки, 8 проверок качества, партиции `month(published_at)` |
| `lakehouse/gold.py` | стеки из 1, 2, 3 навыков, число вакансий и точная медиана |
| `lakehouse/gold_v1.py`, `gold_v2.py` | две версии витрины, метки `hw3` и `rule10`, история снапшотов, сравнение |
| `lakehouse/hw3_reference.py`, `reconcile.py` | SQL из ДЗ3 в DuckDB и построчная сверка с версией `hw3` |
| `lakehouse/sql_spark.py` | усложнение: Spark SQL через Iceberg JdbcCatalog поверх того же SQLite |
| `lakehouse/archive.py` | архив каталога и таблиц для сдачи |

## Решения

| что | почему |
|---|---|
| bronze через PyArrow, а не Spark | шаг ничего не считает, PyArrow читает 850 МБ CSV за 5-6 с и отдаёт Arrow прямо в PyIceberg |
| Spark читает Parquet по плану PyIceberg | в базовом варианте с таблицами работает PyIceberg, а Spark только считает; delete-файлов нет, это проверяется |
| запись из Spark через Arrow и PyIceberg | silver 6 707 строк и gold 197 тыс строк помещаются в память драйвера, отдельный коннектор не нужен |
| правила варианта, навыков и зарплаты как в ДЗ3, границы зарплаты 15 тыс - 1 млн | версия `hw3` должна сверяться с ДЗ3 один к одному |
| граница слова в регулярках записана явно | `\b` в Java 17 и в ДЗ3 (Python `re.ASCII`, RE2) ведут себя по-разному рядом с кириллицей |
| `percentile`, а не `percentile_approx` | точная медиана с интерполяцией, как `median()` в DuckDB |
| `min_n_rule` колонкой в витрине | по любой строке видно, по какому правилу посчитана медиана |
| метки Iceberg `hw3` и `rule10` | версии читаются по имени, а не по номеру снапшота |
| Java из образа Temurin | на этой машине отстают часы, `apt-get update` в Docker отказывался работать |
| Spark SQL как усложнение | проверяет, что каталог общий: PyIceberg пишет, Spark читает метаданные и историю, и наоборот |
