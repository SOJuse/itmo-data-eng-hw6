"""Gold, вторая версия: медиана с 10 вакансий, перезапись таблицы, история снапшотов, сравнение с hw3"""
import pandas as pd
import pyarrow.compute as pc

from lakehouse.env import GOLD, RESULTS, catalog, spark
from lakehouse.gold import build

MIN_N = 10
KEYS = ["k", "stack"]


def main():
    cat = catalog()
    ss = spark("dz6-gold-v2")
    _, data = build(ss, cat, MIN_N)

    table = cat.load_table(GOLD)
    table.overwrite(data)
    table = cat.load_table(GOLD)
    table.manage_snapshots().create_tag(table.current_snapshot().snapshot_id, "rule10").commit()
    table = cat.load_table(GOLD)

    pd.set_option("display.width", 200)
    print("\n## history (metadata log of current snapshot)")
    # integer_object_nulls: иначе pandas превратит id с пустым parent_id во float и потеряет цифры
    print(table.inspect.history().to_pandas(integer_object_nulls=True).to_string(index=False))
    print("\n## snapshots")
    snaps = table.inspect.snapshots().to_pandas(integer_object_nulls=True)
    snaps["summary"] = snaps["summary"].map(
        lambda s: {k: v for k, v in s if k in ("added-records", "deleted-records", "total-records")})
    print(snaps[["committed_at", "snapshot_id", "parent_id", "operation", "summary"]].to_string(index=False))
    print("\n## refs")
    print(table.inspect.refs().to_pandas()[["name", "type", "snapshot_id"]].to_string(index=False))

    hw3 = table.scan(snapshot_id=table.snapshot_by_name("hw3").snapshot_id).to_arrow()
    cur = table.scan().to_arrow()
    print(f"\nhw3 rows {hw3.num_rows}, rule min_n {set(pc.unique(hw3['min_n_rule']).to_pylist())}; "
          f"current rows {cur.num_rows}, rule min_n {set(pc.unique(cur['min_n_rule']).to_pylist())}")

    old, new = hw3.to_pandas(), cur.to_pandas()
    m = old.merge(new, on=KEYS, suffixes=("_hw3", "_new"), how="outer", indicator=True)
    if not (m["_merge"] == "both").all() or not (m["n_vacancies_hw3"] == m["n_vacancies_new"]).all():
        raise RuntimeError("набор стеков и частоты не должны меняться, меняется только правило медианы")
    had, has = m["median_salary_hw3"].notna(), m["median_salary_new"].notna()
    same = m[had & has]
    changed = int(((same["median_salary_hw3"] - same["median_salary_new"]).abs() > 1e-6).sum())
    lost = int((had & ~has).sum())
    print(f"medians: hw3 {int(had.sum())}, new {int(has.sum())}, appeared {int((~had & has).sum())}, "
          f"disappeared {lost}, changed value {changed}")

    by_k = m.groupby("k").agg(stacks=("stack", "size"), median_hw3=("median_salary_hw3", "count"),
                              median_new=("median_salary_new", "count")).reset_index()
    print(by_k.to_string(index=False))
    by_k.to_csv(RESULTS / "versions_by_k.csv", index=False)

    appeared = m[~had & has].sort_values(["k", "n_vacancies_new", "stack"], ascending=[True, False, True])
    print("\nnew medians, largest stacks of each size:")
    for k in (1, 2, 3):
        part = appeared[appeared["k"] == k].head(5)
        print(part[["stack", "n_vacancies_new", "n_salary_new", "median_salary_new"]]
              .rename(columns=lambda c: c.replace("_new", "")).to_string(index=False))

    print("\n## same query on both versions: top-5 skills by median, at least 10 salaries")
    for name, frame in (("hw3", old.rename(columns=lambda c: c.replace("_hw3", ""))),
                        ("current", new.rename(columns=lambda c: c.replace("_new", "")))):
        q = frame[(frame["k"] == 1) & frame["median_salary"].notna() & (frame["n_salary"] >= 10)]
        q = q.sort_values(["median_salary", "stack"], ascending=[False, True]).head(5)
        print(f"{name}:")
        print(q[["stack", "n_vacancies", "n_salary", "median_salary"]].to_string(index=False))


if __name__ == "__main__":
    main()
