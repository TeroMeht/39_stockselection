"""Step 2: price + market cap filter (with SIC classification)
In:  data/universe_raw.csv
Out: data/universe_filtered.csv, data/universe_dropped.csv
Cache: data/ticker_details_cache.csv  (resumable, appended after every call)
"""

import asyncio
import csv
from pathlib import Path
import time

import pandas as pd
from core.config import settings

from data_sources.polygon._client import from_config, connect, disconnect
from data_sources.polygon._source import PolygonHistoricalSource
from data_sources._errors import SourceError


DATA_DIR = Path(__file__).resolve().parent.parent / "data"
in_path = DATA_DIR / "01_universe_raw.csv"
out_path = DATA_DIR / "02_pre_filtered.csv"
dropped_path = DATA_DIR / "02_universe_dropped.csv"


MIN_PRICE = settings.MIN_PRICE
MIN_MARKET_CAP = settings.MIN_MARKET_CAP




async def main() -> None:
    raw = pd.read_csv(in_path)
    print(f"Loaded {len(raw)} raw tickers from {in_path}")
    dropped = []

    source = await connect(from_config(settings))
    hist = PolygonHistoricalSource(source)
    try:
        # ---- Stage 1: snapshot prices (1 call) ----
        snapshot = await hist.fetch_snapshot()
        prices = {}
        for t in snapshot:
            px = (t.get("day") or {}).get("c") or (t.get("prevDay") or {}).get("c")
            if px:
                prices[t["ticker"]] = float(px)
        raw["last_price"] = raw["symbol"].map(prices)
        no_price = raw[raw["last_price"].isna()].assign(reason="no_price")
        priced = raw.dropna(subset=["last_price"])

        # ---- Stage 2: price filter ----
        low = priced[priced["last_price"] <= MIN_PRICE].assign(reason="low_price")
        priced = priced[priced["last_price"] > MIN_PRICE].copy()
        print(f"No price: {len(no_price)} | price <= {MIN_PRICE}: {len(low)} | survivors: {len(priced)}")
        dropped += [no_price, low]

        # ---- Stage 3: ticker details, concurrent, in memory ----
        symbols = list(priced["symbol"])
        print(f"Fetching details for {len(symbols)} tickers")

        sem = asyncio.Semaphore(10)
        details: dict[str, dict] = {}
        failed: list[str] = []
        done = 0
        total = len(symbols)
        t0 = time.time()

        async def fetch_one(sym: str) -> None:
            nonlocal done
            async with sem:
                try:
                    details[sym] = await hist.fetch_ticker_details(sym)
                except SourceError as e:
                    if "404" in str(e):
                        details[sym] = {}
                    else:
                        print(f"  FAILED {sym}: {e}")
                        failed.append(sym)
            done += 1
            if done % 100 == 0 or done == total:
                rate = done / (time.time() - t0)
                eta = (total - done) / rate if rate else 0
                print(f"  {done}/{total} ({100 * done / total:.0f}%)")

        await asyncio.gather(*(fetch_one(s) for s in symbols))


    finally:
        await disconnect(source)

    if failed:
        print(f"{len(failed)} symbols failed. Re-run to retry them. No output written.")
        return

    # ---- Stage 4: market cap filter ----
    priced["market_cap"] = pd.to_numeric(priced["symbol"].map(lambda s: details[s].get("market_cap")), errors="coerce")
    priced["sic_code"] = priced["symbol"].map(lambda s: details[s].get("sic_code"))
    priced["sic_description"] = priced["symbol"].map(lambda s: details[s].get("sic_description"))


    no_cap = priced[priced["market_cap"].isna()].assign(reason="no_market_cap")
    with_cap = priced.dropna(subset=["market_cap"])
    small = with_cap[with_cap["market_cap"] <= MIN_MARKET_CAP].assign(reason="small_cap")
    final = with_cap[with_cap["market_cap"] > MIN_MARKET_CAP]
    final = final.sort_values("market_cap", ascending=False).reset_index(drop=True)
    dropped += [no_cap, small]

    final.to_csv(out_path, index=False)
    pd.concat(dropped).to_csv(dropped_path, index=False)

    print(f"Raw: {len(raw)} | no cap: {len(no_cap)} | small cap: {len(small)} | final: {len(final)}")
    print(f"Wrote {out_path}")
    print(f"Wrote {dropped_path}")
    print(final.head(10)[["symbol", "name", "last_price", "market_cap", "sic_description"]].to_string(index=False))


asyncio.run(main())