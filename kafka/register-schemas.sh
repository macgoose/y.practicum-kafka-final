#!/usr/bin/env bash
set -euo pipefail

script_dir=$(dirname -- "${BASH_SOURCE[0]}")
registry_url="${SCHEMA_REGISTRY_URL:-http://localhost:8081}"

# Schema Registry expects the schema document as a string inside a JSON object.
if [[ "$#" -eq 0 ]]; then
    set -- shop.products.raw shop.products.allowed client.requests client.recommendations
fi
for topic in "$@"; do
    case "$topic" in
        shop.products.raw|shop.products.allowed) schema_file="$script_dir/schemas/shop-products.json" ;;
        client.requests) schema_file="$script_dir/schemas/client-requests.json" ;;
        client.recommendations) schema_file="$script_dir/schemas/client-recommendations.json" ;;
        *) printf 'Неизвестный топик: %s\n' "$topic" >&2; exit 1 ;;
    esac

    printf 'Регистрация %s-value\n' "$topic"
    jq -n --rawfile schema "$schema_file" '{schemaType: "JSON", schema: $schema}' |
        curl --fail-with-body --silent --show-error \
            --header 'Content-Type: application/vnd.schemaregistry.v1+json' \
            --data-binary @- "$registry_url/subjects/$topic-value/versions?normalize=true"
    printf '\n'
done
