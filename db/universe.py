import pandas as pd
import psycopg2.extras


def table_columns(conn, table: str) -> list[str]:
    """Insertable columns of a table, in table order. Columns with a default
    (like last_refresh) are left out so the database fills them in."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT column_name
              FROM information_schema.columns
             WHERE table_schema = current_schema()
               AND table_name = %s
               AND column_default IS NULL
             ORDER BY ordinal_position;
            """,
            (table,),
        )
        return [row[0] for row in cur.fetchall()]


def replace_all_symbols(conn, df: pd.DataFrame) -> tuple[int, int]:
    """
    Delete every row in active_symbols and insert the DataFrame, using the
    table's own columns. Returns (deleted, inserted). Caller commits.
    """
    columns = table_columns(conn, "active_symbols")

    missing = set(columns) - set(df.columns)
    if missing:
        raise ValueError(f"CSV is missing columns the table has: {sorted(missing)}")
    extra = set(df.columns) - set(columns)
    if extra:
        print(f"Ignoring CSV columns not in the table: {sorted(extra)}")

    data = df[columns].astype(object).where(df[columns].notna(), None)  # NaN -> NULL
    rows = list(data.itertuples(index=False, name=None))

    with conn.cursor() as cur:
        cur.execute("DELETE FROM active_symbols;")
        deleted = cur.rowcount
        psycopg2.extras.execute_values(
            cur,
            f"INSERT INTO active_symbols ({', '.join(columns)}) VALUES %s",
            rows,
            page_size=500,
        )
    return deleted, len(rows)