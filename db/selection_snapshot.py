"""
Sync DB operations for weekly stock-selection snapshots.

selection_runs    -- one row per weekly run (params, counts, status)
selection_results -- one row per (run, symbol): passed/dropped + metrics

All functions use the caller's transaction; nothing commits here.
"""

from __future__ import annotations

import json
import logging
from datetime import date

import pandas as pd
import psycopg2.extras

from db.utils import clean
from db.utils import table_schema

log = logging.getLogger(__name__)



# --- WRITES -----------------------------------------------------------------

def create_run(
    conn,
    run_date: date,
    config: dict,
) -> int:
    """Insert a run row with status 'running' and return its run_id."""
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO selection_runs (run_date, config)
            VALUES (%s, %s)
            RETURNING run_id;
            """,
            (run_date, json.dumps(config, default=str)),
        )
        return int(cur.fetchone()[0])


def save_results(conn, run_id: int, df: pd.DataFrame, page_size: int = 1000) -> int:

    schema = [c for c in table_schema(conn, "selection_results") if c.name != "run_id"]
    columns = [c.name for c in schema]
    int_columns = {c.name for c in schema if c.data_type in ("integer", "bigint", "smallint")}
    required = {c.name for c in schema if not c.nullable}

    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"df is missing required columns: {sorted(missing)}")

    absent = [c for c in columns if c not in df.columns]
    if absent:
        log.warning("selection_results columns not in DataFrame, stored as NULL: %s", absent)
        df = df.assign(**{c: None for c in absent})

    rows = []
    for rec in df[columns].itertuples(index=False, name=None):
        values = []
        for col, v in zip(columns, rec):
            v = clean(v)
            if v is not None and col in int_columns:
                v = int(v)                      # 1234.0 -> 1234
            values.append(v)
        rows.append((run_id, *values))

    with conn.cursor() as cur:
        psycopg2.extras.execute_values(
            cur,
            f"INSERT INTO selection_results (run_id, {', '.join(columns)}) VALUES %s",
            rows,
            page_size=page_size,
        )
    return len(rows)


def finish_run(
    conn,
    run_id: int,
    trading_days: int,
    failed_days: list[date],
    counts: dict,
) -> None:
    """Mark the run complete and store funnel counts and failed fetch days."""
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE selection_runs
               SET status = 'complete',
                   finished_at = now(),
                   trading_days = %s,
                   failed_days = %s,
                   counts = %s
             WHERE run_id = %s;
            """,
            (
                trading_days,
                json.dumps([str(d) for d in failed_days]),
                json.dumps(counts, default=str),
                run_id,
            ),
        )


def fail_run(conn, run_id: int, error: str) -> None:
    """Mark a run failed (error text stored in counts). Use on a fresh connection."""
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE selection_runs
               SET status = 'failed',
                   finished_at = now(),
                   counts = %s
             WHERE run_id = %s;
            """,
            (json.dumps({"error": error}), run_id),
        )


# --- READS ------------------------------------------------------------------

def _table_schema(conn, table: str) -> list[tuple[str, str, bool]]:
    """[(column_name, data_type, is_nullable)] in table order."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT column_name, data_type, is_nullable = 'YES'
              FROM information_schema.columns
             WHERE table_schema = current_schema() AND table_name = %s
             ORDER BY ordinal_position;
            """,
            (table,),
        )
        return cur.fetchall()





def get_latest_run_id(conn, as_of: date) -> int | None:
    """Latest complete run with run_date <= as_of, or None."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT run_id FROM selection_runs
             WHERE status = 'complete' AND run_date <= %s
             ORDER BY run_date DESC, run_id DESC
             LIMIT 1;
            """,
            (as_of,),
        )
        row = cur.fetchone()
    return int(row[0]) if row else None


def get_universe_as_of(conn, as_of: date) -> pd.DataFrame:
    """
    Point-in-time universe for backtests: the passed symbols of the latest
    complete run on or before ``as_of``. Apply it to trading days AFTER the
    run's run_date to avoid look-ahead. Columns: run_date + every column of
    selection_results.
    """
    run_id = get_latest_run_id(conn, as_of)

    if run_id is None:
        # same columns as a normal result, just no rows
        cols = ["run_date"] + [name for name, _, _ in _table_schema(conn, "selection_results")]
        return pd.DataFrame(columns=cols)

    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT s.run_date, r.*
              FROM selection_results r
              JOIN selection_runs s USING (run_id)
             WHERE r.run_id = %s AND r.passed
             ORDER BY r.adv_dollar DESC NULLS LAST;
            """,
            (run_id,),
        )
        cols = [d[0] for d in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)


def get_funnel(conn, run_id: int) -> dict[str, int]:
    """{drop_reason or 'passed': count} for one run."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT COALESCE(drop_reason, 'passed'), COUNT(*)
              FROM selection_results
             WHERE run_id = %s
             GROUP BY 1
             ORDER BY 2 DESC;
            """,
            (run_id,),
        )
        return {reason: int(n) for reason, n in cur.fetchall()}


def list_runs(conn, limit: int = 20) -> pd.DataFrame:
    """Recent runs with their status, config and counts."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT run_id, run_date, status, started_at, finished_at,
                   trading_days, counts, config
              FROM selection_runs
             ORDER BY run_date DESC, run_id DESC
             LIMIT %s;
            """,
            (limit,),
        )
        cols = [d[0] for d in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)