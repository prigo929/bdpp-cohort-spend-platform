-- extract/minio.sql: incarca batch-ul zilnic extras din PostgreSQL in MinIO raw zone.
-- Rulare din radacina repo-ului:
--   RUN_DATE=2025-12-30 duckdb < extract/minio.sql
-- Feed-urile externe statice/istorice (refunds.csv, customer_extracts) se incarca separat
-- prin extract/minio_feeds.sql, pentru a nu fi re-copiate integral la fiecare rulare zilnica.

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

SET VARIABLE orders_in = 'landed/run_date=' || getvariable('run_date') || '/orders.csv';
SET VARIABLE orders_out = 's3://' || getvariable('minio_bucket') || '/q01/raw/orders/run_date=' || getvariable('run_date') || '/orders.parquet';

SET VARIABLE lines_in = 'landed/run_date=' || getvariable('run_date') || '/order_lines.csv';
SET VARIABLE lines_out = 's3://' || getvariable('minio_bucket') || '/q01/raw/order_lines/run_date=' || getvariable('run_date') || '/order_lines.parquet';

SET VARIABLE customers_in = 'landed/run_date=' || getvariable('run_date') || '/customers.csv';
SET VARIABLE customers_out = 's3://' || getvariable('minio_bucket') || '/q01/raw/customers/run_date=' || getvariable('run_date') || '/customers.parquet';

COPY (
    SELECT * FROM read_csv(
        getvariable('orders_in'),
        types = {
            'order_id': 'BIGINT',
            'customer_id': 'INTEGER',
            'status': 'VARCHAR',
            'channel': 'VARCHAR',
            'created_at': 'TIMESTAMP'
        }
    )
) TO (getvariable('orders_out')) (FORMAT parquet);

COPY (
    SELECT * FROM read_csv(
        getvariable('lines_in'),
        types = {
            'order_line_id': 'BIGINT',
            'order_id': 'BIGINT',
            'product_id': 'INTEGER',
            'quantity': 'INTEGER',
            'unit_price': 'DECIMAL(10,2)'
        }
    )
) TO (getvariable('lines_out')) (FORMAT parquet);

COPY (
    SELECT * FROM read_csv(
        getvariable('customers_in'),
        types = {
            'customer_id': 'INTEGER',
            'email': 'VARCHAR',
            'city': 'VARCHAR'
        }
    )
) TO (getvariable('customers_out')) (FORMAT parquet);
