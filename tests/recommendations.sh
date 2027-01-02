#!/usr/bin/env bash
# Requires Spark 3.5, the built worker JAR and jq. No Kafka or HDFS needed.
set -euo pipefail
project=$(realpath "$(dirname "$0")/..")
worker="$project/services/recommendations-worker/target/recommendations-worker-0.1.0-SNAPSHOT.jar"
[[ -f $worker ]] || { echo "Build recommendations-worker first" >&2; exit 1; }
root=$(mktemp -d)
cd "$root"
mkdir -p products client-requests
"${SPARK_HOME:?}/bin/spark-submit" --master 'local[2]' --conf spark.sql.shuffle.partitions=2 \
    --class ru.practicum.marketplace.recommendations.RecommendationsWorker \
    "$worker" "file://$root" "$project/analytics/recommendations.sql" > spark.log 2>&1 &
pid=$!
trap 'kill "$pid" 2>/dev/null || true; wait "$pid" || true' EXIT

wait_for_batch() {
    local deadline=$((SECONDS + 90))
    until [[ -f recommendations/checkpoint/commits/$1 ]]; do
        if ! kill -0 "$pid" || (( SECONDS >= deadline )); then
            tail -60 spark.log >&2
            exit 1
        fi
        sleep 1
    done
}

mkdir client-requests/partition-0
echo '{"topic":"r","partition":0,"offset":0,"payload":{"request_id":"a","type":"RECOMMENDATIONS_REQUESTED","user_id":"u"}}' > batch
mv batch client-requests/partition-0/0.jsonl
wait_for_batch 0
jq -se 'length == 1 and .[0].request_id == "a" and .[0].product_ids == []' recommendations/outbox/0/part-*

mkdir products/partition-0
echo '{"topic":"p","partition":0,"offset":0,"payload":{"product_id":"x","name":"Watch"}}' > products/partition-0/0.jsonl
echo '{"topic":"r","partition":0,"offset":1,"payload":{"request_id":"b","type":"PRODUCT_SEARCH","user_id":"u","query":"watch"}}' > batch
mv batch client-requests/partition-0/1.jsonl
wait_for_batch 1
[[ ! -d recommendations/outbox/1 ]]

cat > batch <<'JSON'
{"topic":"r","partition":0,"offset":2,"payload":{"request_id":"c","type":"RECOMMENDATIONS_REQUESTED","user_id":"u"}}
{"topic":"r","partition":0,"offset":3,"payload":{"request_id":"d","type":"RECOMMENDATIONS_REQUESTED","user_id":"u"}}
{"topic":"r","partition":0,"offset":4,"payload":{"request_id":"e","type":"RECOMMENDATIONS_REQUESTED","user_id":"new"}}
JSON
mv batch client-requests/partition-0/2-4.jsonl
wait_for_batch 2
jq -se 'map(.request_id) | sort == ["c","d","e"]' recommendations/outbox/2/part-*
jq -se 'all(.[]; .product_ids == ["x"])' recommendations/outbox/2/part-*
