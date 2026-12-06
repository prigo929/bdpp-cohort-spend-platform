-- extract/Q01_ingestion_numbers.sql: verificare raw zone MinIO + audit refunds + calcul volume 1x si 100x
-- Rulare din radacina repo-ului:
--   duckdb < extract/Q01_ingestion_numbers.sql

LOAD httpfs;

SET VARIABLE minio_endpoint = coalesce(nullif(getenv('MINIO_ENDPOINT'), ''), 'localhost:59000');

CREATE OR REPLACE SECRET minio (
    TYPE s3,
    KEY_ID 'minioadmin',
    SECRET 'minioadmin',
    ENDPOINT (getvariable('minio_endpoint')),
    URL_STYLE 'path',
    USE_SSL false
);

-- Partea A: fisierele din MinIO si numarul de randuri per run_date
SELECT filename, round(size / 1024.0 / 1024.0, 4) AS mib
FROM read_blob('s3://lab/q01/raw/*/*/*')
ORDER BY filename;

SELECT 'orders' AS source, run_date, count(*) AS rows
FROM read_parquet('s3://lab/q01/raw/orders/*/*.parquet', hive_partitioning = true)
GROUP BY run_date
UNION ALL
SELECT 'order_lines', run_date, count(*)
FROM read_parquet('s3://lab/q01/raw/order_lines/*/*.parquet', hive_partitioning = true)
GROUP BY run_date
UNION ALL
SELECT 'customers', run_date, count(*)
FROM read_parquet('s3://lab/q01/raw/customers/*/*.parquet', hive_partitioning = true)
GROUP BY run_date
UNION ALL
SELECT 'refunds', run_date, count(*)
FROM read_csv('s3://lab/q01/raw/refunds/*/*.csv', hive_partitioning = true, all_varchar = true)
GROUP BY run_date
UNION ALL
SELECT 'customer_extracts', run_date, count(*)
FROM read_csv('s3://lab/q01/raw/customer_extracts/*/*.csv.gz', hive_partitioning = true, all_varchar = true)
GROUP BY run_date
ORDER BY source, run_date;

-- Partea B: audit refunds.csv (cheie compusa, duplicate si datele duplicatelor)
SELECT
    count(*) AS raw_rows,
    count(DISTINCT (order_id, refunded_at, feed_date, amount, reason, items)) AS distinct_rows,
    count(*) - count(DISTINCT (order_id, refunded_at, feed_date, amount, reason, items)) AS duplicate_rows,
    count(DISTINCT order_id) AS distinct_orders
FROM read_csv('data/refunds.csv', types = {'amount': 'DECIMAL(10,2)', 'items': 'VARCHAR'});

SELECT feed_date, count(*) AS duplicated_rows
FROM (
    SELECT order_id, refunded_at, feed_date, amount, reason, items
    FROM read_csv('data/refunds.csv', types = {'amount': 'DECIMAL(10,2)', 'items': 'VARCHAR'})
    GROUP BY ALL
    HAVING count(*) > 1
)
GROUP BY feed_date
ORDER BY feed_date;

-- Partea C: volume calculate (full extract si o zi, la 1x si 100x)
WITH stats AS (
    SELECT 'orders' AS tbl,
           (SELECT count(*) FROM read_csv('landed/*/orders.csv', types = {'order_id': 'BIGINT'})) AS full_rows_1x,
           (SELECT sum(size) FROM read_blob('landed/*/orders.csv')) AS full_bytes_1x,
           1096.0 AS period_days
    UNION ALL
    SELECT 'order_lines',
           (SELECT count(*) FROM read_csv('landed/*/order_lines.csv', types = {'order_line_id': 'BIGINT'})),
           (SELECT sum(size) FROM read_blob('landed/*/order_lines.csv')),
           1096.0
    UNION ALL
    SELECT 'customers',
           (SELECT count(*) FROM read_csv('landed/run_date=2025-12-31/customers.csv')),
           (SELECT sum(size) FROM read_blob('landed/run_date=2025-12-31/customers.csv')),
           1.0
    UNION ALL
    SELECT 'refunds_csv',
           (SELECT count(*) FROM read_csv('data/refunds.csv', all_varchar = true)),
           (SELECT sum(size) FROM read_blob('data/refunds.csv')),
           1096.0
    UNION ALL
    SELECT 'customer_extracts_gz',
           (SELECT count(*) FROM read_csv('data/customers/*/*.csv.gz', all_varchar = true)),
           (SELECT sum(size) FROM read_blob('data/customers/*/*.csv.gz')),
           36.0
)
SELECT
    tbl,
    full_rows_1x,
    round(full_bytes_1x / 1024.0 / 1024.0, 2) AS full_mib_1x,
    round(full_rows_1x / period_days, 0) AS daily_or_run_rows_1x,
    round((full_bytes_1x / period_days) / 1024.0, 2) AS daily_or_run_kib_1x,
    full_rows_1x * 100 AS full_rows_100x,
    round((full_bytes_1x * 100) / 1024.0 / 1024.0 / 1024.0, 2) AS full_gib_100x,
    round((full_rows_1x * 100) / period_days, 0) AS daily_or_run_rows_100x,
    round(((full_bytes_1x * 100) / period_days) / 1024.0 / 1024.0, 2) AS daily_or_run_mib_100x
FROM stats
ORDER BY tbl;
