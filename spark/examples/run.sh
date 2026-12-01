#!/usr/bin/env bash
set -euo pipefail
case "${1:-}" in
  final) script=16_final_project.scala ;;
  parallelism) script=15_parallelism.scala ;;
  raw) script=01_raw_orders.scala ;;
  paid) script=02_paid_orders.scala ;;
  revenue) script=03_revenue.scala ;;
  event-time) script=04_event_time.scala ;;
  tumbling) script=05_tumbling.scala ;;
  sliding) script=06_sliding.scala ;;
  finalized) script=07_finalized.scala ;;
  dedup) script=08_dedup.scala ;;
  join) script=09_join.scala ;;
  recovery) script=10_recovery.scala ;;
  parquet) script=11_parquet.scala ;;
  kafka-sink) script=12_kafka_sink.scala ;;
  postgres) script=13_postgres.scala ;;
  parquet-read) script=14_parquet_read.scala ;;
  *) echo 'Usage: run.sh raw|paid|revenue|event-time|tumbling|sliding|finalized|dedup|join|recovery|parquet|kafka-sink|postgres|parquet-read|parallelism|final' >&2; exit 2 ;;
esac
if [[ "$script" != 0[123]_* && "$script" != 15_* ]]; then
  export LAB_RUN_ID="${2:?Supply a unique lab run ID}"
  [[ "$LAB_RUN_ID" =~ ^[A-Za-z0-9_-]+$ ]] || { echo 'Invalid run ID' >&2; exit 2; }
fi
# Use the jars resolved into the image during build, with no Maven downloads at runtime.
jars=$(find /opt/lab/ivy/jars -name '*.jar' -print | sort | paste -sd, -)
test -n "$jars"
master=${SPARK_MASTER_URL:-local[4]}
extra=()
if [[ "$master" == spark://* ]]; then
  extra+=(--conf spark.driver.host=spark --conf spark.cores.max=4 --executor-cores 2 --executor-memory 1g)
fi
exec /opt/spark/bin/spark-shell --master "$master" --driver-memory 1g "${extra[@]}" \
  --conf spark.sql.shuffle.partitions=3 --conf spark.sql.session.timeZone=UTC \
  --conf spark.driver.extraJavaOptions=-Duser.timezone=UTC --conf spark.ui.port=4040 --conf spark.driver.bindAddress=0.0.0.0 \
  --jars "$jars" -i "/opt/lab/examples/$script"
