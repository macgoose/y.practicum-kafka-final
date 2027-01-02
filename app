#!/usr/bin/env bash
set -euo pipefail

usage() {
    cat <<'HELP'
./app products [products.json]
./app search user-42 "умные часы"
./app recommendations user-42
HELP
}
invalid() { usage >&2; exit 2; }

case "${1:-}" in
    products)
        (( $# <= 2 )) || invalid
        service=shop-api
        if (( $# == 2 )); then
            [[ -f "$2" && -r "$2" ]] || { echo "Не удалось открыть $2" >&2; exit 2; }
            products=$(realpath -- "$2")
        else
            products=services/shop-api/src/main/resources/products.json
        fi
        set -- "--shop.products-file=file:$products" ;;
    search|recommendations)
        if [[ $1 == search ]]; then
            (( $# == 3 )) || invalid
        else
            (( $# == 2 )) || invalid
        fi
        for arg in "$@"; do [[ $arg != --* && -n $arg ]] || invalid; done
        service=client-api ;;
    --help|-h|'') usage; exit 0 ;;
    *) invalid ;;
esac

cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
jar="services/$service/target/$service-0.1.0-SNAPSHOT.jar"
config="kafka/.auth/$service.properties"
if [[ ! -r $jar || ! -r $config ]]; then
    echo 'Сначала запустите ./start.sh' >&2
    exit 1
fi
export KAFKA_BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP_SERVERS:-localhost:9092,localhost:9093,localhost:9094}"
run=(java -jar "$jar" "--spring.config.additional-location=file:./$config" --logging.level.root=ERROR)
if [[ $service == client-api ]]; then
    exec "${run[@]}" "$@"
fi
"${run[@]}" "$@"
echo "Kafka приняла товары. Ожидаю обновления каталога..." >&2

# Connect appends the product versions and blocklist changes to separate JSONL files.
deadline=$((SECONDS + 30))
while (( SECONDS < deadline )); do
    catalog=catalog/data/products.jsonl
    blocks=catalog/data/blocklist.jsonl
    [[ -f $catalog ]] || catalog=/dev/null
    [[ -f $blocks ]] || blocks=/dev/null
    if jq -e --slurpfile rows "$catalog" --slurpfile blocks "$blocks" '
        (reduce $blocks[] as $b ({}; .[$b.product_id] = $b.blocked)) as $blocked |
        (reduce $rows[] as $p ({}; .[$p.product_id][$p.updated_at] = true)) as $seen |
        all(.[]; $blocked[.product_id] or $seen[.product_id][.updated_at])
    ' "$products" >/dev/null; then
        echo "Каталог обновлён."
        exit 0
    fi
    sleep 1
done
echo "За 30 секунд не все товары появились в каталоге. Проверьте фильтр и Kafka Connect." >&2
exit 1
