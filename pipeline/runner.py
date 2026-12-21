from __future__ import annotations

import asyncio
from datetime import date, timedelta
from pathlib import Path

import pandas as pd

from core.config import settings
from data_sources.polygon._client import from_config, connect as connect_polygon, disconnect
from data_sources.polygon._source import PolygonHistoricalSource
from db.connection import connect
from db.initdb import create_database,create_schema
from db.selection_snapshot import create_run, fail_run, finish_run, get_git_commit, save_results
from db.universe import replace_all_symbols
from pipeline import fetch
from pipeline.filters import filter_liquidity, filter_market_cap, filter_price

DATA_DIR = Path(__file__).resolve().parent.parent / "data"


def _lookback_days(today: date, n: int) -> list[date]:
    """The n calendar days before today, newest first."""
    return [today - timedelta(days=i) for i in range(1, n + 1)]


async def collect(today: date) -> dict:

    
    """All stages. Fetching is async, the filters in between are plain functions."""
    universe = fetch.fetch_universe()
    print(f"Universe: {len(universe)} tickers")

    source = await connect_polygon(from_config(settings))
    hist = PolygonHistoricalSource(source)

    try:
        prices = await fetch.fetch_prices(hist)

        s1 = filter_price(universe, 
                          prices, 
                          settings.MIN_PRICE)
        
        print(f"Price filter:      kept {len(s1.kept)}, dropped {len(s1.dropped)}")

        details = await fetch.fetch_details(hist, list(s1.kept["symbol"]))

        s2 = filter_market_cap(s1.kept, 
                               details, 
                               settings.MIN_MARKET_CAP)
    
        print(f"Market cap filter: kept {len(s2.kept)}, dropped {len(s2.dropped)}")

        days = _lookback_days(today, settings.LOOKBACK_DAYS)
        bars, trading_days, failed_days = await fetch.fetch_daily_bars(hist, days, set(s2.kept["symbol"]))

    finally:
        await disconnect(source)

    s3 = filter_liquidity(
        s2.kept, bars,
        min_adv=settings.MIN_ADV_DOLLAR,
        atr_period=settings.ATR_PERIOD,
        min_atr_pct=settings.MIN_ATR_PCT,
    )
    print(f"Liquidity/ATR:     kept {len(s3.kept)}, dropped {len(s3.dropped)}")

    dropped = pd.concat([s1.dropped, s2.dropped, s3.dropped], ignore_index=True)
    return {
        "universe_size": len(universe),
        "final": s3.kept,
        "dropped": dropped,
        "trading_days": trading_days,
        "failed_days": failed_days,
    }


def run_pipeline() -> None:
    # Database and tables are created if they don't exist yet.
    db_name, created = create_database()
    print(f"Database '{db_name}' " + ("CREATED" if created else "already exists"))

    today = date.today()
    config = {                       # only parameters that affect the result, no secrets
        "MIN_PRICE": settings.MIN_PRICE,
        "MIN_MARKET_CAP": settings.MIN_MARKET_CAP,
        "LOOKBACK_DAYS": settings.LOOKBACK_DAYS,
        "MIN_ADV_DOLLAR": settings.MIN_ADV_DOLLAR,
        "ATR_PERIOD": settings.ATR_PERIOD,
        "MIN_ATR_PCT": settings.MIN_ATR_PCT,
    }

    with connect() as conn:
        result = create_schema(conn)
        run_id = create_run(conn, today, config, get_git_commit())
        conn.commit()                # committed now, so a crash leaves a 'failed' row

    for name, was_created in result.items():
        print(f"  table {name:<20} {'CREATED' if was_created else 'already exists'}")
    print(f"Started run {run_id}")

    try:
        out = asyncio.run(collect(today))
        final, dropped = out["final"], out["dropped"]
        if final.empty:
            raise RuntimeError("No symbols passed the filters, refusing to replace the universe")

        counts = {
            "input": out["universe_size"],
            "final": len(final),
            **dropped["reason"].value_counts().to_dict(),
        }
        if out["failed_days"]:
            print(f"WARNING: {len(out['failed_days'])} days failed, ADV may be understated")

        # CSVs for inspection only; the database is the source of truth
        DATA_DIR.mkdir(exist_ok=True)
        final.to_csv(DATA_DIR / "final.csv", index=False)
        dropped.to_csv(DATA_DIR / "dropped.csv", index=False)

        all_rows = pd.concat([
            final.assign(passed=True, drop_reason=None),
            dropped.rename(columns={"reason": "drop_reason"}).assign(passed=False),
        ], ignore_index=True)

        with connect() as conn:      # one transaction: snapshot + universe + status
            save_results(conn, run_id, all_rows)
            deleted, inserted = replace_all_symbols(conn, final)
            finish_run(conn, run_id, out["trading_days"], out["failed_days"], counts)
            conn.commit()

        print(f"Run {run_id}: {counts}")
        print(f"active_symbols: deleted {deleted}, inserted {inserted}")

    except Exception as e:
        with connect() as conn:      # fresh connection, the failed one may be unusable
            fail_run(conn, run_id, repr(e))
            conn.commit()
        raise