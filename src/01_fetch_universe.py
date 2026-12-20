"""Step 1: fetch US common-stock universe -> data/universe_raw.csv"""

from io import StringIO
from pathlib import Path

import pandas as pd
import requests


# src\01_fetch_universe.py -> src\ -> project root -> data\
DATA_DIR = Path(__file__).resolve().parent.parent / "data"
out_path = DATA_DIR / "01_universe_raw.csv"

NASDAQ_URL = "https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqlisted.txt"
OTHER_URL = "https://www.nasdaqtrader.com/dynamic/SymDir/otherlisted.txt"
EXCHANGE_MAP = {"N": "NYSE", "A": "NYSE American"}


def download(url: str) -> pd.DataFrame:
    print(f"Downloading {url}")
    resp = requests.get(url, timeout=30)
    resp.raise_for_status()
    df = pd.read_csv(StringIO(resp.text), sep="|", dtype=str)
    return df[~df.iloc[:, 0].str.startswith("File Creation Time", na=False)]


# NASDAQ-listed
df = download(NASDAQ_URL)
df = df[(df["Test Issue"] == "N") & (df["ETF"] == "N") & (df["Financial Status"] == "N")]
nasdaq = pd.DataFrame({"symbol": df["Symbol"], "name": df["Security Name"], "exchange": "NASDAQ"})

# NYSE / NYSE American
df = download(OTHER_URL)
df = df[(df["Test Issue"] == "N") & (df["ETF"] == "N") & (df["Exchange"].isin(EXCHANGE_MAP))]
other = pd.DataFrame({
    "symbol": df["ACT Symbol"],
    "name": df["Security Name"],
    "exchange": df["Exchange"].map(EXCHANGE_MAP),
})

# Combine and clean
universe = pd.concat([nasdaq, other], ignore_index=True)
universe = universe.dropna(subset=["symbol", "name"])
universe = universe[universe["symbol"].str.match(r"^[A-Z]+$", na=False)]

bad_names = (
    r"\b(?:Warrant|Warrants|Right|Rights|Unit|Units|Preferred|"
    r"Notes?|Debenture|Trust Preferred|Depositary)\b"
)
universe = universe[~universe["name"].str.contains(bad_names, case=False, regex=True, na=False)]
universe = universe.drop_duplicates(subset=["symbol"]).sort_values("symbol").reset_index(drop=True)

universe.to_csv(out_path, index=False)

print(f"Total common stocks: {len(universe)}")
print(universe["exchange"].value_counts().to_string())
print(f"Saved to {out_path}")