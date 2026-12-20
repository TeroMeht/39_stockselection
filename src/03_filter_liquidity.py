import asyncio
from datetime import date, timedelta
from pathlib import Path

import pandas as pd

from data_sources.polygon._client import from_config, connect, disconnect
from data_sources.polygon._source import PolygonHistoricalSource
from data_sources._errors import SourceError


from core.config import settings


DATA_DIR = Path(__file__).resolve().parent.parent / "data"
in_path = DATA_DIR / "02_pre_filtered.csv"
out_path = DATA_DIR / "03_universe_filtered.csv"
dropped_path = DATA_DIR / "03_universe_dropped_liquidity.csv"


LOOKBACK_DAYS = settings.LOOKBACK_DAYS
MIN_SAMPLE_DAYS = settings.MIN_SAMPLE_DAYS
MIN_ADV_DOLLAR = settings.MIN_ADV_DOLLAR

ATR_PERIOD = settings.ATR_PERIOD
MIN_ATR_PCT = settings.MIN_ATR_PCT

universe = pd.read_csv(in_path)
print(f"Loaded {len(universe)} tickers from {in_path}")
keep = set(universe["symbol"])

today = date.today()
days = [today - timedelta(days=i) for i in range(1, LOOKBACK_DAYS + 1)]
days = [d for d in days if d.weekday() < 5]
print(f"Fetching grouped daily bars for {len(days)} weekdays")



async def fetch_all_days():
    source = await connect(from_config(settings))
    hist = PolygonHistoricalSource(source)

    bars: dict[str, list[tuple[date, float, int]]] = {}
    trading_days = 0
    failed_days: list[date] = []

    try:
        for d in days:
            try:
                results = await hist.fetch_grouped_day(d)
            except SourceError as e:
                print(f"  FAILED {d}: {e}")
                failed_days.append(d)
                continue
            if not results:
                print(f"  {d}: no data")
                continue
            trading_days += 1
            matched = 0
            for row in results:
                sym = row.get("T")
                if sym in keep and row.get("c") and row.get("v") and row.get("h") and row.get("l"):
                    bars.setdefault(sym, []).append(
                        (d, float(row["h"]), float(row["l"]), float(row["c"]), int(row["v"]))
                    )
                    matched += 1
            print(f"  {d}: {matched} / {len(keep)} universe tickers")
    finally:
        await disconnect(source)

    return bars, trading_days, failed_days


bars, trading_days, failed_days = asyncio.run(fetch_all_days())

print(f"Trading days with data: {trading_days}")
if failed_days:
    print(f"WARNING: {len(failed_days)} days failed, ADV may be understated: {sorted(failed_days)}")
print(f"Tickers with any daily bars: {len(bars)} / {len(universe)}")


# ---- Stage B: ADV$ ----
def adv_dollar(sym: str) -> tuple[float | None, int]:
    rows = sorted(bars.get(sym, []), key=lambda x: x[0], reverse=True)[:20]
    if len(rows) < MIN_SAMPLE_DAYS:
        return None, len(rows)
    return sum(c * v for _, _, _, c, v in rows) / len(rows), len(rows)


def atr_pct(sym: str) -> float | None:
    rows = sorted(bars.get(sym, []), key=lambda x: x[0])  # oldest -> newest
    if len(rows) < ATR_PERIOD + 1:  # need prev close for first TR
        return None
    rows = rows[-(ATR_PERIOD + 1):]
    trs = []
    for (_, _, _, prev_c, _), (_, h, l, c, _) in zip(rows, rows[1:]):
        trs.append(max(h - l, abs(h - prev_c), abs(l - prev_c)))
    atr = sum(trs) / len(trs)
    return atr / rows[-1][3] * 100  # % of last close


adv = {s: adv_dollar(s) for s in universe["symbol"]}
universe["adv_dollar"] = universe["symbol"].map(lambda s: adv[s][0])
universe["sample_days"] = universe["symbol"].map(lambda s: adv[s][1])
universe["atr_pct"] = universe["symbol"].map(atr_pct)




# ---- Stage C: filter ----
insufficient = universe[universe["adv_dollar"].isna() | universe["atr_pct"].isna()].copy()
insufficient["reason"] = "insufficient_history"

with_data = universe.dropna(subset=["adv_dollar", "atr_pct"])

illiquid = with_data[with_data["adv_dollar"] <= MIN_ADV_DOLLAR].copy()
illiquid["reason"] = "illiquid"

liquid = with_data[with_data["adv_dollar"] > MIN_ADV_DOLLAR]

low_atr = liquid[liquid["atr_pct"] < MIN_ATR_PCT].copy()
low_atr["reason"] = "low_atr"

final = liquid[liquid["atr_pct"] >= MIN_ATR_PCT]
final = final.sort_values("adv_dollar", ascending=False).reset_index(drop=True)

final.to_csv(out_path, index=False)
pd.concat([insufficient, illiquid, low_atr]).to_csv(dropped_path, index=False)

print(f"Input: {len(universe)} | insufficient: {len(insufficient)} | "
      f"illiquid: {len(illiquid)} | ATR% < {MIN_ATR_PCT}: {len(low_atr)} | final: {len(final)}")
print(final.head(15)[["symbol", "name", "adv_dollar", "atr_pct"]].to_string(index=False))