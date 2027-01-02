#!/usr/bin/env bash
set -euo pipefail

project_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd "$project_dir"
if [[ "$#" -eq 0 ]]; then
    if command -v docker >/dev/null; then
        set -- docker compose
    else
        set -- podman-compose
    fi
fi
compose=("$@" -f "$project_dir/compose.yml")

# podman-compose exec -T still attaches stdin. Startup does not read terminal input.
exec </dev/null

# Собираем все Java-модули и готовим сертификаты и файлы учётных данных.
"${MAVEN:-mvn}" -B -ntp -f services/pom.xml package
bash kafka/generate-kafka-tls.sh
bash kafka/generate-kafka-auth.sh
bash kafka/generate-schema-registry-auth.sh

# Запускаем хранилища и ждём, пока к ним можно будет подключиться.
"${compose[@]}" up -d kafka-1 kafka-2 kafka-3 mirror-1 mirror-2 mirror-3 namenode datanode spark-master spark-worker
for broker in kafka-1 mirror-1; do
    deadline=$((SECONDS + 90))
    until quorum_status=$(timeout 10s "${compose[@]}" exec -T "$broker" /opt/kafka/bin/kafka-metadata-quorum.sh \
        --bootstrap-server "$broker:29092" --command-config /etc/kafka/auth/admin.properties \
        describe --status 2>&1); do
        if (( SECONDS >= deadline )); then
            printf 'Kafka на %s не ответила за 90 секунд.\n' "$broker" >&2
            printf '%s\n' "$quorum_status" >&2
            exit 1
        fi
        sleep 2
    done
done

bash kafka/create-topics.sh "$@"
bash kafka/configure-kafka-acls.sh "$@"
bash kafka/configure-product-filter.sh "$@"
bash kafka/configure-catalog-connect.sh "$@"
bash kafka/configure-hdfs-ingest.sh "$@"
bash kafka/configure-recommendations-publisher.sh "$@"
"${compose[@]}" up -d schema-registry mirror-maker

deadline=$((SECONDS + 90))
until curl --max-time 3 -fsS http://localhost:8081/subjects > /dev/null 2>&1; do
    if (( SECONDS >= deadline )); then
        printf 'Schema Registry не ответил за 90 секунд.\n' >&2
        exit 1
    fi
    sleep 2
done
SCHEMA_REGISTRY_URL=http://localhost:8081 bash kafka/register-schemas.sh

deadline=$((SECONDS + 90))
until curl --max-time 3 -fsS 'http://localhost:9870/jmx?qry=Hadoop:service=NameNode,name=FSNamesystemState' 2>/dev/null |
    jq -e '.beans[0].NumLiveDataNodes >= 1' > /dev/null; do
    if (( SECONDS >= deadline )); then
        printf 'HDFS не зарегистрировал DataNode за 90 секунд.\n' >&2
        exit 1
    fi
    sleep 2
done
"${compose[@]}" exec -T namenode hdfs dfs -mkdir -p \
    /analytics/products /analytics/client-requests /analytics/recommendations
"${compose[@]}" exec -T namenode hdfs dfs -chown kafka-ingest /analytics/products /analytics/client-requests
"${compose[@]}" exec -T namenode hdfs dfs -chown spark /analytics/recommendations
mkdir -p catalog/data
"${compose[@]}" up -d kafka-to-hdfs product-filter catalog-connect recommendations-worker recommendations-publisher
"${compose[@]}" ps
