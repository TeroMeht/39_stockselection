from __future__ import annotations

from dataclasses import dataclass

import pandas as pd


@dataclass
class StageResult:
    kept: pd.DataFrame
    dropped: pd.DataFrame      # has a 'reason' column


def _split(df: pd.DataFrame, keep_mask, reason: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    return df[keep_mask], df[~keep_mask].assign(reason=reason)


def filter_price(universe: pd.DataFrame, prices: dict[str, float], min_price: float) -> StageResult:
    df = universe.assign(last_price=universe["symbol"].map(prices))
    kept, no_price = _split(df, df["last_price"].notna(), "no_price")
    kept, low = _split(kept, kept["last_price"] > min_price, "low_price")
    return StageResult(kept, pd.concat([no_price, low]))


def filter_market_cap(df: pd.DataFrame, details: dict[str, dict], min_cap: float) -> StageResult:
    df = df.assign(
        market_cap=pd.to_numeric(df["symbol"].map(lambda s: details[s].get("market_cap")), errors="coerce"),
        sic_code=df["symbol"].map(lambda s: details[s].get("sic_code")),
        sic_description=df["symbol"].map(lambda s: details[s].get("sic_description")),
    )
    kept, no_cap = _split(df, df["market_cap"].notna(), "no_market_cap")
    kept, small = _split(kept, kept["market_cap"] > min_cap, "too_small_cap")
    kept = kept.assign(market_cap=kept["market_cap"].round().astype("int64"))
    return StageResult(kept, pd.concat([no_cap, small]))


def filter_liquidity(
    df: pd.DataFrame,
    bars: dict[str, list[tuple]],       # sym -> [(date, high, low, close, volume), ...]
    *,
    min_adv: float,
    atr_period: int,
    min_atr_pct: float,
    adv_days: int = 20,
) -> StageResult:
    def metrics(sym: str):
        rows = sorted(bars.get(sym, []), key=lambda r: r[0])          # oldest -> newest
        adv_rows = rows[-adv_days:]
        adv = (sum(c * v for _, _, _, c, v in adv_rows) / len(adv_rows))
        atr_rows = rows[-atr_period:]
        atr = (sum((h - l) / c * 100 for _, h, l, c, _ in atr_rows) / len(atr_rows)
               if len(atr_rows) >= atr_period else None)
        return adv, len(adv_rows), atr

    m = df["symbol"].map(metrics)
    df = df.assign(
        adv_dollar=m.map(lambda x: x[0]),
        atr_pct=m.map(lambda x: x[2]),
    )

    kept, insufficient = _split(df, df["adv_dollar"].notna() & df["atr_pct"].notna(), "insufficient_history")
    kept, illiquid = _split(kept, kept["adv_dollar"] > min_adv, "illiquid")
    kept, low_atr = _split(kept, kept["atr_pct"] >= min_atr_pct, "low_atr")
    kept = kept.sort_values("adv_dollar", ascending=False).reset_index(drop=True)
    return StageResult(kept, pd.concat([insufficient, illiquid, low_atr]))