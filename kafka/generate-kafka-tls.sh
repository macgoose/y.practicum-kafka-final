#!/usr/bin/env bash
set -euo pipefail

script_dir=$(dirname -- "${BASH_SOURCE[0]}")
kafka_dir=$(cd -- "$script_dir" && pwd)
tls_dir="$kafka_dir/.tls"
nodes=(kafka-1 kafka-2 kafka-3 mirror-1 mirror-2 mirror-3)

# Если CA уже создан, проверяем наличие файлов всех узлов.
if [[ -f "$tls_dir/ca.crt" ]]; then
    for node in "${nodes[@]}"; do
        if [[ ! -s "$tls_dir/$node.pem" ]]; then
            printf 'Отсутствует сертификат узла: %s\n' "$tls_dir/$node.pem" >&2
            exit 1
        fi
    done
    printf 'Используем существующие сертификаты из %s\n' "$tls_dir"
    exit 0
fi

# Готовим файлы в закрытом каталоге. При выходе trap удалит незавершённый результат.
umask 077
work_dir=$(mktemp -d "$kafka_dir/.tls.XXXXXX")
trap 'rm -rf -- "$work_dir"' EXIT

# Создаём локальный CA для обоих кластеров.
openssl req -x509 -newkey rsa:3072 -noenc -sha256 -days 3650 \
    -subj '/CN=Practicum Kafka CA' \
    -addext 'basicConstraints=critical,CA:TRUE' \
    -addext 'keyUsage=critical,keyCertSign,cRLSign' \
    -keyout "$work_dir/ca.key" \
    -out "$work_dir/ca.crt"

# Для каждого узла создаём ключ и запрос на сертификат, затем подписываем запрос.
for node in "${nodes[@]}"; do
    openssl req -new -newkey rsa:2048 -noenc \
        -subj "/CN=$node" \
        -keyout "$work_dir/node.key" \
        -out "$work_dir/node.csr"

    # Имена DNS и IP должны совпадать с адресами подключения из Compose и с хоста.
    cat > "$work_dir/node.ext" <<EXTENSIONS
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth,clientAuth
subjectAltName=DNS:$node,DNS:localhost,IP:127.0.0.1
EXTENSIONS

    openssl x509 -req \
        -in "$work_dir/node.csr" \
        -CA "$work_dir/ca.crt" \
        -CAkey "$work_dir/ca.key" \
        -CAcreateserial -days 365 -sha256 \
        -extfile "$work_dir/node.ext" \
        -out "$work_dir/node.crt"

    # Kafka читает ключ и цепочку сертификатов из одного PEM-файла.
    cat "$work_dir/node.key" "$work_dir/node.crt" "$work_dir/ca.crt" > "$work_dir/$node.pem"
    chmod 644 "$work_dir/$node.pem"
done

rm -- "$work_dir/node.key" "$work_dir/node.csr" "$work_dir/node.ext" "$work_dir/node.crt" "$work_dir/ca.srl"
# Контейнеры читают отдельные смонтированные файлы, а каталог на хосте закрыт.
chmod 644 "$work_dir/ca.crt"
mv -T -- "$work_dir" "$tls_dir"
printf 'Сертификаты созданы в %s\n' "$tls_dir"
