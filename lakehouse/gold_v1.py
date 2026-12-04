"""Gold, первая версия: правило ДЗ3 (медиана от 30 вакансий с зарплатой), метка hw3"""
from lakehouse.env import GOLD, catalog, recreate, spark
from lakehouse.gold import SCHEMA, build

MIN_N = 30
TAG = "hw3"


def main():
    cat = catalog()
    ss = spark("dz6-gold-v1")
    _, data = build(ss, cat, MIN_N)

    table = recreate(cat, GOLD, SCHEMA, properties={"comment": "стеки навыков варианта 8, частота и медиана"})
    table.append(data)
    table = cat.load_table(GOLD)
    snap = table.current_snapshot()
    table.manage_snapshots().create_tag(snap.snapshot_id, TAG).commit()
    table = cat.load_table(GOLD)
    print(f"{GOLD}: snapshot {snap.snapshot_id} ({snap.summary.operation.value}, "
          f"{snap.summary['added-records']} records), tag '{TAG}' -> "
          f"{table.snapshot_by_name(TAG).snapshot_id}")


if __name__ == "__main__":
    main()
