#!/usr/bin/env bash
# Task 2 / Steps 2-4: price audit (Hadoop Streaming) then Hive clean/rejected
# tables. Run on the EMR primary node from the repository root.
#   bash scripts/task2/run_price_audit.sh v1
# Logs (with YARN application IDs, counters and Hive query IDs) go to
# evidence/task2/. Commit the logs, not the data.
set -euo pipefail

RUN="${1:-v1}"
ROOT="/user/hadoop/quant-kings"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
LOGDIR="evidence/task2"
JOBDIR="scripts/task2/price_audit"
STREAMING_JAR="$(ls /usr/lib/hadoop/hadoop-streaming.jar /usr/lib/hadoop-mapreduce/hadoop-streaming.jar 2>/dev/null | head -1)"
mkdir -p "$LOGDIR"

echo "== Step 2: Hadoop Streaming price audit ($RUN) =="
hdfs dfs -rm -r -f -skipTrash "$ROOT/audit/prices/$RUN"
start=$(date +%s)
hadoop jar "$STREAMING_JAR" \
  -D mapreduce.job.name="qk-price-audit-$RUN" \
  -D stream.num.map.output.key.fields=2 \
  -D mapreduce.partition.keypartitioner.options=-k1,1 \
  -D mapreduce.job.reduces=4 \
  -files "$JOBDIR/mapper.py,$JOBDIR/reducer.py" \
  -input "$ROOT/raw/prices/all_stocks_5yr.csv" \
  -output "$ROOT/audit/prices/$RUN" \
  -mapper "python3 mapper.py" \
  -reducer "python3 reducer.py" \
  -partitioner org.apache.hadoop.mapred.lib.KeyFieldBasedPartitioner \
  2>&1 | tee "$LOGDIR/price-audit-streaming-$RUN-$STAMP.log"
echo "streaming_seconds=$(( $(date +%s) - start ))" | tee -a "$LOGDIR/price-audit-streaming-$RUN-$STAMP.log"

echo "== Step 3: stage the team-reviewed jump list =="
hdfs dfs -mkdir -p "$ROOT/config/price_event_review"
hdfs dfs -put -f config/price_event_review.csv "$ROOT/config/price_event_review/"

echo "== Step 4: Hive tables and reconciliation =="
start=$(date +%s)
hive --hivevar root="$ROOT" --hivevar run="$RUN" -f sql/task2/01_price_tables.hql \
  2>&1 | tee "$LOGDIR/price-tables-hive-$RUN-$STAMP.log"
echo "hive_seconds=$(( $(date +%s) - start ))" | tee -a "$LOGDIR/price-tables-hive-$RUN-$STAMP.log"
