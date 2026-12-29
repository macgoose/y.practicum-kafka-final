#!/usr/bin/env bash
set -euo pipefail

script_dir=$(dirname -- "${BASH_SOURCE[0]}")
kafka_dir=$(cd -- "$script_dir" && pwd)
auth_dir="$kafka_dir/.auth"
registry_config="$auth_dir/schema-registry.properties"
registration_file="$auth_dir/primary/schema-registry.scram"

if [[ -s "$registry_config" && -s "$registration_file" ]]; then
    printf 'Используем существующую учётку Schema Registry.\n'
    exit 0
fi
if [[ ! -d "$auth_dir/primary" ]]; then
    printf 'Сначала запустите generate-kafka-auth.sh.\n' >&2
    exit 1
fi

umask 077
work_dir=$(mktemp -d "$auth_dir/.registry.XXXXXX")
trap 'rm -rf -- "$work_dir"' EXIT
password=$(openssl rand -hex 32)

printf 'SCRAM-SHA-512=iterations=8192,password=%s\n' "$password" > "$work_dir/schema-registry.scram"
cat > "$work_dir/schema-registry.properties" <<PROPERTIES
kafkastore.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="schema-registry" password="$password";
PROPERTIES

# Файлы монтируются в контейнеры, но на хосте находятся внутри закрытой .auth.
chmod 644 "$work_dir/schema-registry.scram" "$work_dir/schema-registry.properties"
mv -- "$work_dir/schema-registry.scram" "$registration_file"
mv -- "$work_dir/schema-registry.properties" "$registry_config"
printf 'Учётка Schema Registry подготовлена.\n'
