"""Step 4: sync universe_liquid.csv into the monitored_symbols table
In:  data/universe_liquid.csv
Out: Postgres monitored_symbols (insert new, update existing, deactivate removed)
"""

from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

# adjust to wherever your db helpers live now
from db.connection import connect
from db.universe import (
    count_symbols,
    deactivate_symbols,
    fetch_symbol_active_map,
    upsert_symbols,
)

DRY_RUN = True      # True: show planned changes and roll back. False: write to the database.

DATA_DIR = Path(__file__).resolve().parent.parent / "data"
in_path = DATA_DIR / "03_universe_filtered.csv"


def nullable(v) -> str | None:
    """None / NA / NaN / blank -> None, otherwise stripped string."""
    if v is None or pd.isna(v):
        return None
    s = str(v).strip()
    return s or None


def sample(items, n: int = 10) -> str:
    items = sorted(items)
    if not items:
        return "(none)"
    return ", ".join(items[:n]) + (f" ... (+{len(items) - n} more)" if len(items) > n else "")


df = pd.read_csv(in_path, dtype={"sic_code": "string", "sic_description": "string"})
print(f"Loaded {len(df)} tickers from {in_path}")
df["market_cap"] = df["market_cap"].astype("int64")
df["adv_dollar"] = df["adv_dollar"].astype("int64")
print(f"SIC present for {int(df['sic_code'].notna().sum())} / {len(df)} tickers")

new_symbols = set(df["symbol"])
now = datetime.now(timezone.utc)

with connect() as conn:
    current = fetch_symbol_active_map(conn)
    existing = set(current)
    currently_active = {s for s, a in current.items() if a}
    print(f"Table now: {len(current)} rows ({len(currently_active)} active)")

    to_insert = new_symbols - existing
    to_update = new_symbols & existing
    to_reactivate = to_update - currently_active
    to_deactivate = currently_active - new_symbols

    print(f"INSERT {len(to_insert)} | UPDATE {len(to_update)} "
          f"(reactivating {len(to_reactivate)}) | DEACTIVATE {len(to_deactivate)}")
    print(f"  new:         {sample(to_insert)}")
    print(f"  reactivated: {sample(to_reactivate)}")
    print(f"  deactivated: {sample(to_deactivate)}")

    if DRY_RUN:
        print("DRY_RUN is on, nothing written.")
    else:
        rows = [
            (r.symbol, r.exchange, int(r.market_cap), int(r.adv_dollar),
             nullable(r.sic_code), nullable(r.sic_description), now, True)
            for r in df.itertuples()
        ]
        upsert_symbols(conn, rows)
        print(f"Upserted {len(rows)} rows")

        deactivated = deactivate_symbols(conn, list(to_deactivate), now)
        print(f"Deactivated {deactivated} rows")

        conn.commit()
        active_cnt, total_cnt = count_symbols(conn)
        print(f"Committed. Table now: {active_cnt} active / {total_cnt} total")