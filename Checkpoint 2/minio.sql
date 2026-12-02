-- minio.sql: incarca fisierele extrase local si feed-urile externe in MinIO raw zone.
-- DuckDB nu se conecteaza la PostgreSQL. Pentru a doua rulare inlocuiti 2025-12-30 cu 2025-12-31.

LOAD httpfs;

CREATE OR REPLACE SECRET minio (
    TYPE s3,
    KEY_ID 'minioadmin',
    SECRET 'minioadmin',
    ENDPOINT 'localhost:59000',
    URL_STYLE 'path',
    USE_SSL false
);

COPY (
    SELECT * FROM read_csv('landed/run_date=2025-12-30/orders.csv',
                           types = {'order_id': 'BIGINT', 'customer_id': 'INTEGER',
                                    'status': 'VARCHAR', 'channel': 'VARCHAR', 'created_at': 'TIMESTAMP'})
) TO 's3://lab/q01/raw/orders/run_date=2025-12-30/orders.parquet' (FORMAT parquet);

COPY (
    SELECT * FROM read_csv('landed/run_date=2025-12-30/order_lines.csv',
                           types = {'order_line_id': 'BIGINT', 'order_id': 'BIGINT',
                                    'product_id': 'INTEGER', 'quantity': 'INTEGER', 'unit_price': 'DECIMAL(10,2)'})
) TO 's3://lab/q01/raw/order_lines/run_date=2025-12-30/order_lines.parquet' (FORMAT parquet);

COPY (
    SELECT * FROM read_csv('landed/run_date=2025-12-30/customers.csv',
                           types = {'customer_id': 'INTEGER', 'email': 'VARCHAR', 'city': 'VARCHAR'})
) TO 's3://lab/q01/raw/customers/run_date=2025-12-30/customers.parquet' (FORMAT parquet);

COPY (
    SELECT * FROM read_csv('data/refunds.csv', all_varchar = true, header = true)
) TO 's3://lab/q01/raw/refunds/run_date=2025-12-30/refunds.csv' (FORMAT csv, HEADER true);

COPY (
    SELECT * FROM read_csv('data/customers/*/*.csv.gz', hive_partitioning = true, all_varchar = true)
) TO 's3://lab/q01/raw/customer_extracts/run_date=2025-12-30/customer_extracts.csv.gz'
  (FORMAT csv, HEADER true, COMPRESSION gzip);
