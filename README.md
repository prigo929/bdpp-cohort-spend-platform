# Customer Cohort Spend Evolution (Q01 Mini Data Platform)

Academic project for the **Big Data: Persistence Systems and Data Processing Languages** course (Master SDBIS, FEAA, Alexandru Ioan Cuza University of Iași, Prof. Ionuț Hrubaru).

**Target Analytical Question (Q1 — Annex A):**
> *How does spend evolve for customers grouped by the month they first ordered?*

**Target Scale:** 100× shop (100M orders / ~200M order lines across 36 months, ~4.1 GiB Parquet; 1× baseline = 1,000,000 orders, 2,000,001 order lines, 120,000 customers, 96,331 `refunds.csv` rows with 176 exact duplicates).

---

## Project Team (Team Q01)

* **Prigoreanu Alin-Gabriel** — Architecture design, DuckDB pipeline, dimensional & dbt modeling
* **Bîrgovan A. Mihai-Daniel** — PostgreSQL ingestion, MinIO extraction, data quality testing

---

## Repository Structure

```text
├── .gitignore
├── README.md
├── extract/                       # Checkpoint 2 (W10): PostgreSQL -> landed/ -> MinIO raw zone
│   ├── extract.py                 # Single-clock REPEATABLE READ extractor + 2-phase watermark
│   ├── minio.sql                  # Parameterized daily PG raw-zone load (RUN_DATE)
│   ├── minio_feeds.sql            # One-time/static external feeds load (refunds.csv, customer_extracts)
│   ├── run_ingestion.sh           # Atomic runner: extract -> minio.sql -> commit watermark
│   ├── Q01_ingestion_numbers.sql  # MinIO raw-zone checks, refunds duplicate audit, 1x/100x sizing
│   └── requirements.txt
├── storage/                       # Checkpoint 1 (W6): Storage layout & sizing validation
│   └── Q01_storage.sql
└── docs/
    ├── checkpoint_1/              # W6 Storage Layer deliverables & diagrams
    │   ├── Q01_storage.pdf
    │   ├── Q01_storage.docx
    │   ├── checkpoint1_storage_design.md
    │   └── diagrams/
    │       ├── storage_architecture.png
    │       └── storage_architecture.svg
    └── checkpoint_2/              # W10 Ingestion deliverables
        ├── Q01_ingestion.pdf
        └── Q01_ingestion.docx
```

*(Planned for W13/W14: `dbt_project/` and `analysis/` layers. Local runtime directories `data/`, `landed/`, `state/`, `.venv/` live at the repository root and are ignored by `.gitignore`.)*

---

## Checkpoint Progress

### Checkpoint 1 (W6 — Storage Layer Design)
* **Deliverables:** [Q01_storage.pdf](docs/checkpoint_1/Q01_storage.pdf), [checkpoint1_storage_design.md](docs/checkpoint_1/checkpoint1_storage_design.md), [Q01_storage.sql](storage/Q01_storage.sql), and [architecture diagrams](docs/checkpoint_1/diagrams/storage_architecture.svg).
* **Core Decisions:** Columnar Parquet (projection pushdown on `customer_id`, `created_at`, `quantity`, `unit_price`), Hive-style monthly partitioning (`sale_month=YYYY-MM-01`, 36 files averaging ~116.6–120.4 MiB at 100×), single compacted file per partition, and an open table format contract justified for compaction and 40-day late refunds.

### Checkpoint 2 (W10 — Ingestion & Raw Zone)
* **Deliverables:** [Q01_ingestion.pdf](docs/checkpoint_2/Q01_ingestion.pdf), [extract.py](extract/extract.py), [minio.sql](extract/minio.sql), [minio_feeds.sql](extract/minio_feeds.sql), and [Q01_ingestion_numbers.sql](extract/Q01_ingestion_numbers.sql).
* **Key Guarantees:**
  * **Single Clock (`orders.created_at`):** Both `orders` and `order_lines` (`JOIN orders o ON o.order_id = ol.order_id`) filter on the exact same predicate over `(o.created_at, o.order_id)`.
  * **Consistent Snapshot:** `extract.py` runs inside a `REPEATABLE READ READ ONLY` transaction and freezes `(upper_ts, upper_order_id)` before exporting either table.
  * **Boundary & Late Updates:** Uses composite cursor `(o.created_at, o.order_id) > (wm_ts, wm_id)` by default and supports `--lookback-days` for overlap re-reads.
  * **Two-Phase Watermark Atomicity:** `extract.py` writes `pending` to `state/watermarks.json`; `committed` is updated only after `extract/minio.sql` succeeds and `extract.py --commit` runs.
  * **Separated Static Feeds:** Daily runs in `extract/minio.sql` only upload PostgreSQL tables (`orders`, `order_lines`, `customers`) parameterized by `RUN_DATE`, while `extract/minio_feeds.sql` handles static/historical external feeds (`refunds.csv`, `customer_extracts`) with `all_varchar = true` and no business-rule filtering.

---

## Running Checkpoint 2 Ingestion (from Repo Root)

### 1. Install Python Dependency
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r extract/requirements.txt
```

### 2. Initial External Feeds Seed (Once)
```bash
RUN_DATE=2025-12-30 duckdb < extract/minio_feeds.sql
```

### 3. Atomic Daily PostgreSQL Ingestion (Extract -> MinIO -> Commit Watermark)
```bash
# Example bounded initial run:
./extract/run_ingestion.sh 2025-12-30 --until 2025-12-31

# Subsequent incremental run (optionally with lookback window):
./extract/run_ingestion.sh 2025-12-31 --lookback-days 1
```

Or step-by-step:
```bash
python extract/extract.py --run-date 2025-12-31
RUN_DATE=2025-12-31 duckdb < extract/minio.sql && \
  python extract/extract.py --commit --run-date 2025-12-31
```

### 4. Audit Raw Zone & Volumes
```bash
duckdb < extract/Q01_ingestion_numbers.sql
```
