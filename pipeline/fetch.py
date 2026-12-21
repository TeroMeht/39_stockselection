from __future__ import annotations

import asyncio
from datetime import date
from io import StringIO

import pandas as pd
import requests

from data_sources._errors import SourceError

# puuttuu data source conffaus

NASDAQ_URL = "https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqlisted.txt"
OTHER_URL = "https://www.nasdaqtrader.com/dynamic/SymDir/otherlisted.txt"
EXCHANGE_MAP = {"N": "NYSE", "A": "NYSE American"}
BAD_NAMES = (
    r"\b(?:Warrant|Warrants|Right|Rights|Unit|Units|Preferred|"
    r"Notes?|Debenture|Trust Preferred|Depositary)\b"
)


def _download(url: str) -> pd.DataFrame:
    resp = requests.get(url, timeout=30)
    resp.raise_for_status()
    df = pd.read_csv(StringIO(resp.text), sep="|", dtype=str)
    return df[~df.iloc[:, 0].str.startswith("File Creation Time", na=False)]


def fetch_universe() -> pd.DataFrame:
    """Your old step 1: US common stocks from nasdaqtrader (symbol, name, exchange)."""
    df = _download(NASDAQ_URL)
    df = df[(df["Test Issue"] == "N") & (df["ETF"] == "N") & (df["Financial Status"] == "N")]
    nasdaq = pd.DataFrame({"symbol": df["Symbol"], "name": df["Security Name"], "exchange": "NASDAQ"})

    df = _download(OTHER_URL)
    df = df[(df["Test Issue"] == "N") & (df["ETF"] == "N") & (df["Exchange"].isin(EXCHANGE_MAP))]
    other = pd.DataFrame({
        "symbol": df["ACT Symbol"], "name": df["Security Name"],
        "exchange": df["Exchange"].map(EXCHANGE_MAP),
    })

    u = pd.concat([nasdaq, other], ignore_index=True).dropna(subset=["symbol", "name"])
    u = u[u["symbol"].str.match(r"^[A-Z]+$", na=False)]
    u = u[~u["name"].str.contains(BAD_NAMES, case=False, regex=True, na=False)]
    return u.drop_duplicates(subset=["symbol"]).sort_values("symbol").reset_index(drop=True)


async def fetch_prices(hist) -> dict[str, float]:
    prices = {}
    for t in await hist.fetch_snapshot():
        px = (t.get("day") or {}).get("c") or (t.get("prevDay") or {}).get("c")
        if px:
            prices[t["ticker"]] = float(px)
    return prices


async def fetch_details(hist, symbols: list[str], concurrency: int = 10) -> dict[str, dict]:
    sem = asyncio.Semaphore(concurrency)
    details: dict[str, dict] = {}
    failed: list[str] = []

    async def one(sym: str) -> None:
        async with sem:
            try:
                d = await hist.fetch_ticker_details(sym)
            except SourceError as e:
                if "404" in str(e):
                    details[sym] = {}
                else:
                    failed.append(sym)
                return

            if isinstance(d, list):          # list endpoint returns [ {...} ]
                d = d[0] if d else {}
            details[sym] = d if isinstance(d, dict) else {}

    await asyncio.gather(*(one(s) for s in symbols))
    if failed:
        raise RuntimeError(f"{len(failed)} ticker-detail fetches failed, e.g. {failed[:10]}")
    return details




async def fetch_daily_bars(hist, days: list[date], symbols: set[str]):
    bars: dict[str, list[tuple]] = {}
    trading_days = 0
    failed_days: list[date] = []
    for d in days:
        try:
            results = await hist.fetch_grouped_day(d)
        except SourceError:
            failed_days.append(d)
            continue
        if not results:
            continue
        trading_days += 1
        for row in results:
            sym = row.get("T")
            if sym in symbols and row.get("c") and row.get("v") and row.get("h") and row.get("l"):
                bars.setdefault(sym, []).append(
                    (d, float(row["h"]), float(row["l"]), float(row["c"]), int(row["v"]))
                )
    return bars, trading_days, failed_days