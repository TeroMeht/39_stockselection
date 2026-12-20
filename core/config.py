from pathlib import Path

from pydantic_settings import BaseSettings
from data_sources.polygon._config import PolygonSourceConfig

class Settings(PolygonSourceConfig, BaseSettings):
    # --- Database ---
    DATABASE_URL: str

    # --- Stock universe filter thresholds ---
    MIN_PRICE:       float
    MIN_MARKET_CAP:  int
    MIN_ADV_DOLLAR:  int
    LOOKBACK_DAYS:   int
    MIN_SAMPLE_DAYS: int
    ATR_PERIOD: int
    MIN_ATR_PCT: float

    class Config:
        ENV_REPO = Path("C:/codebase/env-repo")
        env_file = ENV_REPO / "39_stockselection.env"
        env_file_encoding = "utf-8"
        case_sensitive = True



settings = Settings()
