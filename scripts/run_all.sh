#!/usr/bin/env bash
# полный прогон ДЗ6 в контейнере, журналы в logs/
# каталог warehouse/ пересоздаётся с нуля
set -euo pipefail
cd "$(dirname "$0")/.."

step() {
  local log=$1; shift
  { echo "\$ $*"; echo "# $(date -Iseconds)"; docker compose run --rm -T spark "$@"; } 2>&1 | tee "logs/$log"
}

docker compose build
rm -rf warehouse results/hw3_reference
mkdir -p logs results

step 01_bronze.log        python -m lakehouse.bronze
step 02_silver.log        python -m lakehouse.silver
step 03_hw3_reference.log python -m lakehouse.hw3_reference
step 04_gold_hw3.log      python -m lakehouse.gold_v1
step 05_reconcile.log     python -m lakehouse.reconcile
step 06_gold_rule10.log   python -m lakehouse.gold_v2
step 07_spark_sql.log     python -m lakehouse.sql_spark
step 08_archive.log       python -m lakehouse.archive
