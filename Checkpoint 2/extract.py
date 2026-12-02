#!/usr/bin/env python3
import argparse
import json
import os
from datetime import datetime, timedelta
from pathlib import Path

try:
    import psycopg
except ImportError:
    import psycopg2 as psycopg


def load_state(state_path: Path) -> dict:
    if state_path.exists():
        return json.loads(state_path.read_text(encoding="utf-8"))
    return {}


def save_state(state_path: Path, state: dict) -> None:
    state_path.parent.mkdir(parents=True, exist_ok=True)
    state_path.write_text(json.dumps(state, indent=2, sort_keys=True), encoding="utf-8")


def copy_query_to_csv(conn, sql: str, out_file: Path) -> int:
    out_file.parent.mkdir(parents=True, exist_ok=True)
    copy_sql = f"COPY ({sql}) TO STDOUT WITH (FORMAT csv, HEADER true)"
    with conn.cursor() as cur:
        if hasattr(cur, "copy"):
            with cur.copy(copy_sql) as copy, open(out_file, "wb") as f:
                for data in copy:
                    f.write(data)
        else:
            with open(out_file, "wb") as f:
                cur.copy_expert(copy_sql, f)
    with open(out_file, "rb") as f:
        lines = sum(1 for _ in f)
    return max(0, lines - 1)


def main() -> None:
    parser = argparse.ArgumentParser(description="Extract Q01 shop tables to landed CSV files.")
    parser.add_argument(
        "--dsn",
        default=os.environ.get(
            "SHOP_PG_DSN",
            "host=localhost port=5432 dbname=w09 user=lab password=lab",
        ),
    )
    parser.add_argument("--run-date", default=datetime.now().strftime("%Y-%m-%d"))
    parser.add_argument("--until", default=None)
    parser.add_argument("--lookback-days", type=int, default=0)
    parser.add_argument("--out-dir", default="landed")
    parser.add_argument("--state-file", default="state/watermarks.json")
    args = parser.parse_args()

    state_path = Path(args.state_file)
    state = load_state(state_path)
    run_dir = Path(args.out_dir) / f"run_date={args.run_date}"
    run_dir.mkdir(parents=True, exist_ok=True)

    orders_wm = state.get("orders_max_created_at")
    lines_wm = state.get("order_lines_max_id", 0)
    until_clause = f"created_at < TIMESTAMP '{args.until}'" if args.until else "TRUE"

    with psycopg.connect(args.dsn) as conn:
        if orders_wm:
            wm_dt = datetime.fromisoformat(orders_wm) - timedelta(days=args.lookback_days)
            orders_filter = f"created_at > TIMESTAMP '{wm_dt.isoformat(sep=' ')}' AND {until_clause}"
        else:
            orders_filter = until_clause

        orders_sql = f"""
            SELECT order_id, customer_id, status, channel, created_at
            FROM orders
            WHERE {orders_filter}
            ORDER BY created_at, order_id
        """.strip()
        n_orders = copy_query_to_csv(conn, orders_sql, run_dir / "orders.csv")

        if args.until:
            lines_sql = f"""
                SELECT ol.order_line_id, ol.order_id, ol.product_id, ol.quantity, ol.unit_price
                FROM order_lines ol
                JOIN orders o ON o.order_id = ol.order_id
                WHERE ol.order_line_id > {int(lines_wm)}
                  AND o.created_at < TIMESTAMP '{args.until}'
                ORDER BY ol.order_line_id
            """.strip()
        else:
            lines_sql = f"""
                SELECT order_line_id, order_id, product_id, quantity, unit_price
                FROM order_lines
                WHERE order_line_id > {int(lines_wm)}
                ORDER BY order_line_id
            """.strip()
        n_lines = copy_query_to_csv(conn, lines_sql, run_dir / "order_lines.csv")

        customers_sql = """
            SELECT customer_id, email, city
            FROM customers
            ORDER BY customer_id
        """.strip()
        n_customers = copy_query_to_csv(conn, customers_sql, run_dir / "customers.csv")

        with conn.cursor() as cur:
            cur.execute(f"SELECT max(created_at)::text FROM orders WHERE {until_clause}")
            new_orders_wm = cur.fetchone()[0]
            if args.until:
                cur.execute(
                    f"""
                    SELECT coalesce(max(ol.order_line_id), 0)
                    FROM order_lines ol
                    JOIN orders o ON o.order_id = ol.order_id
                    WHERE o.created_at < TIMESTAMP '{args.until}'
                    """
                )
            else:
                cur.execute("SELECT coalesce(max(order_line_id), 0) FROM order_lines")
            new_lines_wm = cur.fetchone()[0]

    if new_orders_wm:
        state["orders_max_created_at"] = new_orders_wm
    if new_lines_wm:
        state["order_lines_max_id"] = int(new_lines_wm)
    state["last_run_date"] = args.run_date
    save_state(state_path, state)

    print(
        f"[run_date={args.run_date}] landed orders={n_orders}, "
        f"order_lines={n_lines}, customers={n_customers} -> {run_dir}"
    )


if __name__ == "__main__":
    main()
