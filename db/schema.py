# Order matters: a table must come after any table it references.
TABLES: dict[str, str] = {
    "selection_runs": """
        CREATE TABLE IF NOT EXISTS selection_runs (
            run_id        BIGSERIAL PRIMARY KEY,
            run_date      DATE NOT NULL,
            started_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
            finished_at   TIMESTAMPTZ,
            status        TEXT NOT NULL DEFAULT 'running',
            config        JSONB NOT NULL,
            trading_days  INT,
            failed_days   JSONB,
            counts        JSONB
        )
    """,
    "selection_results": """
        CREATE TABLE IF NOT EXISTS selection_results (
            run_id        BIGINT NOT NULL
                          REFERENCES selection_runs(run_id) ON DELETE CASCADE,
            symbol        TEXT NOT NULL,
            passed        BOOLEAN NOT NULL,
            drop_reason   TEXT,
            exchange      TEXT,
            market_cap    BIGINT,
            adv_dollar    DOUBLE PRECISION,
            atr_pct       DOUBLE PRECISION,
            sic_code      TEXT,
            PRIMARY KEY (run_id, symbol)
        )
    """,
    "active_symbols": """
        CREATE TABLE IF NOT EXISTS active_symbols (
            symbolid INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            symbol TEXT NOT NULL UNIQUE,
            name             TEXT,
            exchange         TEXT,
            last_price       DOUBLE PRECISION,
            market_cap       BIGINT,
            sic_code         TEXT,
            sic_description  TEXT,
            adv_dollar       DOUBLE PRECISION,
            atr_pct          DOUBLE PRECISION,
            last_refresh     TIMESTAMPTZ NOT NULL DEFAULT now()
        )
    """,
}