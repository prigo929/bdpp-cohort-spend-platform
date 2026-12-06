#!/usr/bin/env python3
"""Incremental PostgreSQL extractor for Q01 landed CSVs with 2-phase watermarks."""

import argparse
import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

try:
    import psycopg
except ImportError:  # pragma: no cover - fallback for environments with psycopg2
    import psycopg2 as psycopg


REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_OUT_DIR = REPO_ROOT / "landed"
DEFAULT_STATE_FILE = REPO_ROOT / "state" / "watermarks.json"


def load_state(state_path: Path) -> dict[str, Any]:
    """Load watermark state, normalizing legacy flat files into committed/pending."""
    if not state_path.exists():
        return {"committed": None, "pending": None}

    raw = json.loads(state_path.read_text(encoding="utf-8"))
    if "committed" in raw or "pending" in raw:
        return {
            "committed": raw.get("committed"),
            "pending": raw.get("pending"),
        }

    # Legacy flat schema migration fallback (drops obsolete order_lines_max_id).
    legacy_ts = raw.get("orders_max_created_at")
    committed = None
    if legacy_ts:
        committed = {
            "orders_max_created_at": legacy_ts,
            "orders_max_order_id": int(raw.get("orders_max_order_id", 0)),
            "run_date": raw.get("last_run_date"),
        }
    return {"committed": committed, "pending": None}


def save_state(state_path: Path, state: dict[str, Any]) -> None:
    """Persist watermark state atomically via temporary file replacement."""
    state_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = state_path.with_suffix(".tmp")
    tmp_path.write_text(
        json.dumps(state, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    tmp_path.replace(state_path)


def validate_iso_timestamp(value: str, flag_name: str) -> datetime:
    """Validate an ISO-8601 date or timestamp argument."""
    try:
        return datetime.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(f"Invalid {flag_name} value '{value}': expected ISO date/timestamp") from exc


def begin_repeatable_read_readonly(conn: Any) -> None:
    """Configure a REPEATABLE READ READ ONLY snapshot before any query executes."""
    if hasattr(conn, "isolation_level") and hasattr(psycopg, "IsolationLevel"):
        conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        conn.read_only = True
    elif hasattr(conn, "set_session"):
        conn.set_session(isolation_level="REPEATABLE READ", readonly=True)
    else:
        with conn.cursor() as cur:
            cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")


def fetch_upper_bound(conn: Any, until: str | None) -> tuple[str | None, int | None]:
    """Freeze the upper (created_at, order_id) bound inside the active snapshot."""
    with conn.cursor() as cur:
        if until:
            until_dt = validate_iso_timestamp(until, "--until")
            cur.execute(
                """
                SELECT created_at::text, order_id
                FROM orders
                WHERE created_at < %s::timestamp
                ORDER BY created_at DESC, order_id DESC
                LIMIT 1
                """,
                (until_dt.isoformat(sep=" "),),
            )
        else:
            cur.execute(
                """
                SELECT created_at::text, order_id
                FROM orders
                ORDER BY created_at DESC, order_id DESC
                LIMIT 1
                """
            )
        row = cur.fetchone()
    if not row or row[0] is None:
        return None, None
    return str(row[0]), int(row[1])


def build_orders_where(
    committed: dict[str, Any] | None,
    upper_ts: str | None,
    upper_order_id: int | None,
    lookback_days: int,
) -> str:
    """Build identical WHERE predicate on alias `o` for orders and order_lines."""
    if upper_ts is None or upper_order_id is None:
        return "FALSE"

    upper_dt = validate_iso_timestamp(upper_ts, "upper_ts")
    upper_clause = (
        f"(o.created_at, o.order_id) <= "
        f"(TIMESTAMP '{upper_dt.isoformat(sep=' ')}', {int(upper_order_id)})"
    )

    if not committed or not committed.get("orders_max_created_at"):
        return upper_clause

    wm_dt = validate_iso_timestamp(committed["orders_max_created_at"], "orders_max_created_at")
    wm_id = int(committed.get("orders_max_order_id", 0))

    if lookback_days > 0:
        lookback_dt = wm_dt - timedelta(days=lookback_days)
        lower_clause = f"o.created_at >= TIMESTAMP '{lookback_dt.isoformat(sep=' ')}'"
    else:
        lower_clause = (
            f"(o.created_at, o.order_id) > "
            f"(TIMESTAMP '{wm_dt.isoformat(sep=' ')}', {wm_id})"
        )

    return f"{lower_clause} AND {upper_clause}"


def compute_next_watermark(
    committed: dict[str, Any] | None,
    upper_ts: str | None,
    upper_order_id: int | None,
    run_date: str,
) -> dict[str, Any] | None:
    """Compute candidate watermark without ever regressing past committed."""
    if upper_ts is None or upper_order_id is None:
        if not committed:
            return None
        return {
            "orders_max_created_at": committed["orders_max_created_at"],
            "orders_max_order_id": int(committed.get("orders_max_order_id", 0)),
            "run_date": run_date,
        }

    if committed and committed.get("orders_max_created_at"):
        prev_tuple = (
            validate_iso_timestamp(committed["orders_max_created_at"], "orders_max_created_at"),
            int(committed.get("orders_max_order_id", 0)),
        )
        curr_tuple = (
            validate_iso_timestamp(upper_ts, "upper_ts"),
            int(upper_order_id),
        )
        if prev_tuple >= curr_tuple:
            return {
                "orders_max_created_at": committed["orders_max_created_at"],
                "orders_max_order_id": int(committed.get("orders_max_order_id", 0)),
                "run_date": run_date,
            }

    return {
        "orders_max_created_at": upper_ts,
        "orders_max_order_id": int(upper_order_id),
        "run_date": run_date,
    }


def copy_query_to_csv(conn: Any, sql: str, out_file: Path) -> int:
    """Stream a PostgreSQL COPY query to CSV and return exported data row count."""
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


def commit_pending_watermark(state_path: Path, expected_run_date: str | None) -> None:
    """Promote pending watermark to committed after MinIO raw-zone load succeeds."""
    state = load_state(state_path)
    pending = state.get("pending")
    if not pending:
        raise RuntimeError(f"No pending watermark to commit in {state_path}")
    if expected_run_date and pending.get("run_date") != expected_run_date:
        raise RuntimeError(
            f"Pending run_date '{pending.get('run_date')}' does not match "
            f"--run-date '{expected_run_date}'"
        )

    state["committed"] = {
        "orders_max_created_at": pending["orders_max_created_at"],
        "orders_max_order_id": int(pending["orders_max_order_id"]),
        "run_date": pending["run_date"],
        "committed_at": datetime.now(timezone.utc).isoformat(),
    }
    state["pending"] = None
    save_state(state_path, state)
    print(
        f"[commit run_date={state['committed']['run_date']}] "
        f"committed=({state['committed']['orders_max_created_at']}, "
        f"order_id={state['committed']['orders_max_order_id']})"
    )


def run_extract(args: argparse.Namespace) -> None:
    """Extract orders, order_lines, and customers in one REPEATABLE READ snapshot."""
    if args.lookback_days < 0:
        raise ValueError("--lookback-days must be >= 0")

    run_date = args.run_date or datetime.now().strftime("%Y-%m-%d")
    state_path = Path(args.state_file)
    state = load_state(state_path)

    if state.get("pending"):
        print(
            f"[WARN] Uncommitted pending watermark from run_date={state['pending'].get('run_date')} "
            "detected; re-extracting from last committed watermark.",
            file=sys.stderr,
        )

    committed = state.get("committed")
    run_dir = Path(args.out_dir) / f"run_date={run_date}"
    run_dir.mkdir(parents=True, exist_ok=True)

    with psycopg.connect(args.dsn) as conn:
        begin_repeatable_read_readonly(conn)
        upper_ts, upper_order_id = fetch_upper_bound(conn, args.until)
        orders_where = build_orders_where(
            committed=committed,
            upper_ts=upper_ts,
            upper_order_id=upper_order_id,
            lookback_days=args.lookback_days,
        )

        orders_sql = f"""
            SELECT o.order_id, o.customer_id, o.status, o.channel, o.created_at
            FROM orders o
            WHERE {orders_where}
            ORDER BY o.created_at, o.order_id
        """.strip()
        n_orders = copy_query_to_csv(conn, orders_sql, run_dir / "orders.csv")

        lines_sql = f"""
            SELECT ol.order_line_id, ol.order_id, ol.product_id, ol.quantity, ol.unit_price
            FROM order_lines ol
            JOIN orders o ON o.order_id = ol.order_id
            WHERE {orders_where}
            ORDER BY ol.order_line_id
        """.strip()
        n_lines = copy_query_to_csv(conn, lines_sql, run_dir / "order_lines.csv")

        customers_sql = """
            SELECT customer_id, email, city
            FROM customers
            ORDER BY customer_id
        """.strip()
        n_customers = copy_query_to_csv(conn, customers_sql, run_dir / "customers.csv")

    next_wm = compute_next_watermark(committed, upper_ts, upper_order_id, run_date)
    if next_wm is not None:
        next_wm["extracted_at"] = datetime.now(timezone.utc).isoformat()
    state["pending"] = next_wm
    save_state(state_path, state)

    print(
        f"[extract run_date={run_date}] landed orders={n_orders}, "
        f"order_lines={n_lines}, customers={n_customers} -> {run_dir} "
        f"(watermark status: pending)"
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Extract Q01 shop tables to landed CSVs with single-clock 2-phase watermarks."
    )
    parser.add_argument(
        "--dsn",
        default=os.environ.get(
            "SHOP_PG_DSN",
            "host=localhost port=5432 dbname=w09 user=lab password=lab",
        ),
    )
    parser.add_argument("--run-date", default=None)
    parser.add_argument("--until", default=None)
    parser.add_argument("--lookback-days", type=int, default=0)
    parser.add_argument("--out-dir", default=str(DEFAULT_OUT_DIR))
    parser.add_argument("--state-file", default=str(DEFAULT_STATE_FILE))
    parser.add_argument(
        "--commit",
        action="store_true",
        help="Commit pending watermark after MinIO raw-zone upload succeeds.",
    )
    return parser


def main() -> None:
    args = build_parser().parse_args()
    if args.commit:
        commit_pending_watermark(Path(args.state_file), args.run_date)
    else:
        run_extract(args)


if __name__ == "__main__":
    main()
