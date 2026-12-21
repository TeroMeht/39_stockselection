"""
Sync DB operations for weekly stock-selection snapshots.

selection_runs    -- one row per weekly run (params, counts, status)
selection_results -- one row per (run, symbol): passed/dropped + metrics

All functions use the caller's transaction; nothing commits here.
"""

from __future__ import annotations

import json
import math
import subprocess
from datetime import date
from typing import Any

import pandas as pd
import psycopg2.extras


RESULT_COLUMNS = [
    "symbol", "passed", "drop_reason", "exchange", "market_cap",
    "adv_dollar", "atr_pct", "sic_code",
]

INT_COLUMNS = {"market_cap"}   # BIGINT columns, must not receive floats like 1234.0



# --- HELPERS ----------------------------------------------------------------


def get_git_commit() -> str | None:
    """Current git commit hash, or None if not in a repo / git missing."""
    try:
        return subprocess.check_output(
            ["git", "rev-parse", "HEAD"], stderr=subprocess.DEVNULL, text=True
        ).strip()
    except (subprocess.SubprocessError, FileNotFoundError):
        return None


def _clean(v: Any) -> Any:
    """Convert NaN/NaT/numpy scalars to plain Python values psycopg2 can adapt."""
    if v is None or v is pd.NaT:
        return None
    if isinstance(v, float) and math.isnan(v):
        return None
    if hasattr(v, "item"):  # numpy scalar -> python
        v = v.item()
        if isinstance(v, float) and math.isnan(v):
            return None
    return v


# --- WRITES -----------------------------------------------------------------


def create_run(
    conn,
    run_date: date,
    config: dict,
    git_commit: str | None = None,
) -> int:
    """Insert a run row with status 'running' and return its run_id."""
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO selection_runs (run_date, config, git_commit)
            VALUES (%s, %s, %s)
            RETURNING run_id;
            """,
            (run_date, json.dumps(config, default=str), git_commit),
        )
        return int(cur.fetchone()[0])


def save_results(conn, run_id: int, df: pd.DataFrame, page_size: int = 1000) -> int:
    """
    Bulk insert one row per symbol for this run. ``df`` needs at least
    ``symbol`` and ``passed``; missing optional columns are stored as NULL.
    Returns the number of rows inserted.
    """
    if df.empty:
        return 0

    missing = {"symbol", "passed"} - set(df.columns)
    if missing:
        raise ValueError(f"df is missing required columns: {sorted(missing)}")

    for col in RESULT_COLUMNS:
        if col not in df.columns:
            df = df.assign(**{col: None})

    rows = []
    for rec in df[RESULT_COLUMNS].itertuples(index=False, name=None):
        values = []
        for col, v in zip(RESULT_COLUMNS, rec):
            v = _clean(v)
            if v is not None and col in INT_COLUMNS:
                v = int(v)
            values.append(v)
        rows.append((run_id, *values))

    with conn.cursor() as cur:
        psycopg2.extras.execute_values(
            cur,
            f"INSERT INTO selection_results (run_id, {', '.join(RESULT_COLUMNS)}) VALUES %s",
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
    run's run_date to avoid look-ahead.
    """
    run_id = get_latest_run_id(conn, as_of)
    if run_id is None:
        return pd.DataFrame(columns=RESULT_COLUMNS + ["run_id", "run_date"])

    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT r.run_id, s.run_date, {', '.join('r.' + c for c in RESULT_COLUMNS)}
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
                   trading_days, git_commit, counts, config
              FROM selection_runs
             ORDER BY run_date DESC, run_id DESC
             LIMIT %s;
            """,
            (limit,),
        )
        cols = [d[0] for d in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)