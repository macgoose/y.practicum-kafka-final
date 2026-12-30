#!/usr/bin/env bash
set -euo pipefail

script_dir=$(dirname -- "${BASH_SOURCE[0]}")
registry_url="${SCHEMA_REGISTRY_URL:-http://localhost:8081}"

# Schema Registry expects the schema document as a string inside a JSON object.
for topic in shop.products.raw.v2 shop.products.allowed.v2 client.requests.v2; do
    case "$topic" in
        shop.products.raw.v2|shop.products.allowed.v2) schema_file="$script_dir/schemas/shop-products.json" ;;
        client.requests.v2) schema_file="$script_dir/schemas/client-requests.json" ;;
    esac

    printf 'Регистрация %s-value\n' "$topic"
    jq -n --rawfile schema "$schema_file" '{schemaType: "JSON", schema: $schema}' |
        curl --fail-with-body --silent --show-error \
            --header 'Content-Type: application/vnd.schemaregistry.v1+json' \
            --data-binary @- "$registry_url/subjects/$topic-value/versions?normalize=true"
    printf '\n'
done
