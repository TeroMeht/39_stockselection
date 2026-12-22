import pandas as pd
import psycopg2.extras
from db.utils import table_schema



def replace_all_symbols(conn, df: pd.DataFrame) -> tuple[int, int]:
    """
    Delete every row in active_symbols and insert the DataFrame, using the
    table's own columns. Returns (deleted, inserted). Caller commits.
    """
    columns = [c.name for c in table_schema(conn, "active_symbols") if not c.has_default]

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