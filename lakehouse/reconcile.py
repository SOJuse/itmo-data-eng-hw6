"""Сверка версии hw3 витрины с расчётом ДЗ3: топ-10 в каждом разрезе и вся таблица построчно"""
import json

import pandas as pd

from lakehouse.env import GOLD, RESULTS, catalog

KEYS = ["skill1", "skill2", "skill3"]


def gold_by_tag(tag: str) -> pd.DataFrame:
    table = catalog().load_table(GOLD)
    snap = table.snapshot_by_name(tag)
    print(f"{GOLD} @ '{tag}' = snapshot {snap.snapshot_id}")
    return table.scan(snapshot_id=snap.snapshot_id).to_pandas()


def reference(k: int) -> pd.DataFrame:
    ref = pd.read_csv(RESULTS / "hw3_reference" / f"stacks_k{k}.csv", keep_default_na=False,
                      na_values=[""], dtype={c: "string" for c in KEYS})
    ref["median_salary"] = ref["median_all"].where(ref["n_salary"] >= 30)
    return ref


def main():
    gold = gold_by_tag("hw3")
    for c in KEYS:
        gold[c] = gold[c].astype("string")
    summary = {}
    for k in (1, 2, 3):
        g = gold[gold["k"] == k]
        r = reference(k)
        m = g.merge(r, on=KEYS, how="outer", suffixes=("_spark", "_hw3"), indicator=True)
        only = m["_merge"].value_counts().to_dict()
        both = m[m["_merge"] == "both"]
        n_diff = int((both["n_vacancies_spark"] != both["n_vacancies_hw3"]).sum())
        s_diff = int((both["n_salary_spark"] != both["n_salary_hw3"]).sum())
        med_s, med_r = both["median_salary_spark"], both["median_salary_hw3"]
        med_diff = int((~((med_s.isna() & med_r.isna()) | ((med_s - med_r).abs() < 1e-6))).sum())
        summary[k] = {"spark_stacks": len(g), "hw3_stacks": len(r),
                      "only_spark": int(only.get("left_only", 0)), "only_hw3": int(only.get("right_only", 0)),
                      "n_vacancies_diff": n_diff, "n_salary_diff": s_diff, "median_diff": med_diff}
        print(f"\nk={k}: spark {len(g)} stacks, hw3 {len(r)} stacks, only spark {summary[k]['only_spark']}, "
              f"only hw3 {summary[k]['only_hw3']}, differing n {n_diff}, n_salary {s_diff}, median {med_diff}")

        top = both.sort_values(["n_vacancies_spark", "stack"], ascending=[False, True]).head(10)
        view = pd.DataFrame({
            "stack": top["stack"],
            "n_hw3": top["n_vacancies_hw3"], "n_spark": top["n_vacancies_spark"],
            "median_hw3": top["median_salary_hw3"].round(), "median_spark": top["median_salary_spark"].round(),
        })
        view["match"] = (view["n_hw3"] == view["n_spark"]) & (
            (view["median_hw3"] == view["median_spark"]) | (view["median_hw3"].isna() & view["median_spark"].isna()))
        print(f"top-10 k={k}:")
        print(view.to_string(index=False))
        view.to_csv(RESULTS / f"reconcile_top10_k{k}.csv", index=False)

    (RESULTS / "reconcile_summary.json").write_text(json.dumps(summary, indent=2), "utf-8")
    ok = all(v["only_spark"] == v["only_hw3"] == v["n_vacancies_diff"] == v["n_salary_diff"]
             == v["median_diff"] == 0 for v in summary.values())
    print(f"\nreconcile: {'all stacks match hw3' if ok else 'there are differences, see above'}")


if __name__ == "__main__":
    main()
