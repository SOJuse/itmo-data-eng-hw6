"""Bronze: все ИТ-вакансии из CSV как есть, все колонки строкой, Parquet в Iceberg"""
import time

import pyarrow as pa
import pyarrow.parquet as pq
from pyarrow import csv

from lakehouse.env import BRONZE, CSV_PATH, catalog, recreate


def read_csv_as_strings(path) -> pa.Table:
    with open(path, encoding="utf-8") as f:
        columns = f.readline().strip().split(",")
    return csv.read_csv(
        path,
        # в описаниях вакансий переносы строк внутри кавычек
        parse_options=csv.ParseOptions(newlines_in_values=True),
        # пустое поле остаётся пустой строкой, отличать «нет значения» будем в silver
        convert_options=csv.ConvertOptions(
            column_types={c: pa.string() for c in columns},
            strings_can_be_null=False,
        ),
    )


def main():
    t0 = time.perf_counter()
    data = read_csv_as_strings(CSV_PATH)
    print(f"csv: {CSV_PATH}, {data.num_rows} rows, {data.num_columns} columns, "
          f"{data.nbytes / 2**20:.0f} MiB in memory, read {time.perf_counter() - t0:.1f} s")

    cat = catalog()
    table = recreate(cat, BRONZE, data.schema,
                     properties={"write.format.default": "parquet"})
    t1 = time.perf_counter()
    table.append(data)
    print(f"appended to {BRONZE} in {time.perf_counter() - t1:.1f} s")

    table = cat.load_table(BRONZE)
    snap = table.current_snapshot()
    print(f"table location: {table.location()}")
    print(f"snapshot {snap.snapshot_id}: {snap.summary.additional_properties}")
    print("schema:")
    for field in table.schema().fields:
        print(f"  {field.field_id:2d} {field.name:16s} {field.field_type}")
    files = [t.file for t in table.scan().plan_files()]
    print(f"data files: {len(files)}, formats: {sorted({f.file_format.name for f in files})}, "
          f"{sum(f.file_size_in_bytes for f in files) / 2**20:.0f} MiB on disk")
    meta = pq.ParquetFile(files[0].file_path.removeprefix("file://")).metadata
    codecs = {meta.row_group(g).column(c).compression
              for g in range(meta.num_row_groups) for c in range(meta.num_columns)}
    print(f"parquet codec: {sorted(codecs)}, row groups in first file: {meta.num_row_groups}")
    print(f"done in {time.perf_counter() - t0:.1f} s")


if __name__ == "__main__":
    main()
