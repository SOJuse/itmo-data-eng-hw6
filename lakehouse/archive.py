"""Архив каталога и таблиц silver и gold для сдачи: SQLite-каталог + папки таблиц

bronze не кладём: это сотни МБ копии исходного CSV, он пересоздаётся первым шагом
"""
import sqlite3
import zipfile
from pathlib import Path

from lakehouse.env import CATALOG_DB, WAREHOUSE

OUT = Path("archive/lakehouse_silver_gold.zip")


def main():
    with sqlite3.connect(CATALOG_DB) as con:
        rows = con.execute("SELECT table_namespace, table_name, metadata_location FROM iceberg_tables "
                           "ORDER BY 1, 2").fetchall()
    print("catalog iceberg_tables:")
    for ns, name, loc in rows:
        print(f"  {ns}.{name}: {loc}")

    OUT.parent.mkdir(exist_ok=True)
    # PyIceberg кладёт таблицы в <ns>.db/, Spark JdbcCatalog - в <ns>/, берём всё, кроме bronze
    files = [CATALOG_DB] + sorted(
        p for p in WAREHOUSE.rglob("*")
        if p.is_file() and p != CATALOG_DB and p.relative_to(WAREHOUSE).parts[0] not in ("bronze.db", "bronze")
    )
    with zipfile.ZipFile(OUT, "w", zipfile.ZIP_DEFLATED) as z:
        for p in files:
            z.write(p, p.relative_to(WAREHOUSE.parent))
    print(f"{OUT}: {len(files)} files, {OUT.stat().st_size / 2**20:.1f} MiB")
    tree = {}
    for p in files[1:]:
        key = "/".join(p.relative_to(WAREHOUSE).parts[:3])
        tree[key] = tree.get(key, 0) + 1
    for k, v in sorted(tree.items()):
        print(f"  {k}: {v} files")


if __name__ == "__main__":
    main()
