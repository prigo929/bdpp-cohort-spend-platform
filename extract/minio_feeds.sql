-- extract/minio_feeds.sql: incarca feed-urile externe statice/istorice in MinIO raw zone.
-- Pastram Raw Zone imutabila (all_varchar = true, fara filtrare/quarantine pe reguli de business;
-- deduplicarea si validarea se fac ulterior in dbt staging).
--
-- Rulare initiala (seed istoric, din radacina repo-ului):
--   RUN_DATE=2025-12-30 duckdb < extract/minio_feeds.sql

LOAD httpfs;

SET VARIABLE run_date = coalesce(nullif(getenv('RUN_DATE'), ''), strftime(current_date, '%Y-%m-%d'));
SET VARIABLE minio_endpoint = coalesce(nullif(getenv('MINIO_ENDPOINT'), ''), 'localhost:59000');
SET VARIABLE minio_bucket = coalesce(nullif(getenv('MINIO_BUCKET'), ''), 'lab');

CREATE OR REPLACE SECRET minio (
    TYPE s3,
    KEY_ID 'minioadmin',
    SECRET 'minioadmin',
    ENDPOINT (getvariable('minio_endpoint')),
    URL_STYLE 'path',
    USE_SSL false
);

SET VARIABLE refunds_out = 's3://' || getvariable('minio_bucket') || '/q01/raw/refunds/run_date=' || getvariable('run_date') || '/refunds.csv';
SET VARIABLE extracts_out = 's3://' || getvariable('minio_bucket') || '/q01/raw/customer_extracts/run_date=' || getvariable('run_date') || '/customer_extracts.csv.gz';

COPY (
    SELECT * FROM read_csv('data/refunds.csv', all_varchar = true, header = true)
) TO (getvariable('refunds_out')) (FORMAT csv, HEADER true);

COPY (
    SELECT * FROM read_csv('data/customers/*/*.csv.gz', hive_partitioning = true, all_varchar = true)
) TO (getvariable('extracts_out')) (FORMAT csv, HEADER true, COMPRESSION gzip);
