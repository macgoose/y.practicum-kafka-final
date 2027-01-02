CREATE OR REPLACE TEMPORARY VIEW product_batches (
    topic STRING,
    partition INT,
    offset BIGINT,
    payload STRUCT<product_id: STRING, name: STRING, updated_at: TIMESTAMP>
) USING json OPTIONS (
    path '${hivevar:products_path}',
    recursiveFileLookup 'true',
    pathGlobFilter '*.jsonl',
    mode 'FAILFAST'
);

CREATE OR REPLACE TEMPORARY VIEW request_batches (
    topic STRING,
    partition INT,
    offset BIGINT,
    payload STRUCT<request_id: STRING, type: STRING, query: STRING, user_id: STRING>
) USING json OPTIONS (
    path '${hivevar:requests_path}',
    recursiveFileLookup 'true',
    pathGlobFilter '*.jsonl',
    mode 'FAILFAST'
);

CREATE OR REPLACE TEMPORARY VIEW allowed_products AS
WITH events AS (
    SELECT topic, partition, offset, first(payload) AS payload
    FROM product_batches
    GROUP BY topic, partition, offset
),
versions AS (
    SELECT
        payload.product_id AS product_id,
        trim(regexp_replace(lower(payload.name), r'(?U)\s+', ' ')) AS product_name,
        row_number() OVER (
            PARTITION BY payload.product_id
            ORDER BY payload.updated_at DESC NULLS LAST, offset DESC, partition, topic
        ) AS version_rank
    FROM events
)
SELECT product_id, product_name
FROM versions
WHERE version_rank = 1;

CREATE OR REPLACE TEMPORARY VIEW client_events AS
SELECT topic, partition, offset, first(payload) AS payload
FROM request_batches
GROUP BY topic, partition, offset;

CREATE OR REPLACE TEMPORARY VIEW recommendation_scores AS
WITH searches AS (
    SELECT
        payload.user_id AS user_id,
        trim(regexp_replace(lower(payload.query), r'(?U)\s+', ' ')) AS phrase
    FROM client_events
    WHERE payload.type = 'PRODUCT_SEARCH'
),
search_counts AS (
    SELECT user_id, phrase, count(*) AS searches
    FROM searches
    WHERE phrase <> ''
    GROUP BY user_id, phrase
)
SELECT searches.user_id, products.product_id, sum(searches.searches) AS score
FROM search_counts AS searches
JOIN allowed_products AS products ON instr(products.product_name, searches.phrase) > 0
GROUP BY GROUPING SETS ((products.product_id), (searches.user_id, products.product_id))
HAVING grouping(searches.user_id) = 1 OR searches.user_id IS NOT NULL;

CREATE OR REPLACE TEMPORARY VIEW ranked_recommendations AS
WITH ranked AS (
    SELECT user_id, product_id, row_number() OVER (
        PARTITION BY user_id
        ORDER BY score DESC, product_id
    ) AS position
    FROM recommendation_scores
)
SELECT
    user_id,
    transform(sort_array(collect_list(struct(position, product_id))), item -> item.product_id) AS product_ids
FROM ranked
WHERE position <= CAST('${hivevar:top_n}' AS INT)
GROUP BY user_id;

INSERT OVERWRITE DIRECTORY '${hivevar:output_path}' USING json
WITH requested_users AS (
    SELECT DISTINCT payload.user_id AS user_id, payload.request_id AS request_id
    FROM ${hivevar:request_source}
    WHERE payload.type = 'RECOMMENDATIONS_REQUESTED' AND payload.user_id IS NOT NULL
),
global_top AS (
    SELECT coalesce(first(product_ids), CAST(array() AS ARRAY<STRING>)) AS product_ids
    FROM ranked_recommendations
    WHERE user_id IS NULL
)
SELECT users.user_id, users.request_id, coalesce(personal.product_ids, global_top.product_ids) AS product_ids
FROM requested_users AS users
LEFT JOIN ranked_recommendations AS personal ON personal.user_id = users.user_id
CROSS JOIN global_top;
