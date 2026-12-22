import pandas as pd
import psycopg2.extras
from db.utils import table_schema



def update_active_symbols(conn, df: pd.DataFrame) -> tuple[int, int]:
    """
    Synchronize active_symbols with the latest selection.

    Existing symbols retain their symbolid.
    New symbols receive a new symbolid.
    Symbols no longer selected are deleted.

    Caller commits.
    """

    columns = [
        c.name
        for c in table_schema(conn, "active_symbols")
        if c.name != "symbolid" and not c.has_default
    ]

    data = df[columns].astype(object).where(df[columns].notna(), None)
    rows = list(data.itertuples(index=False, name=None))

    update_columns = [c for c in columns if c != "symbol"]

    updates = ", ".join(
        f"{c} = EXCLUDED.{c}"
        for c in update_columns
    )

    with conn.cursor() as cur:

        # Insert new symbols and update existing ones
        psycopg2.extras.execute_values(
            cur,
            f"""
            INSERT INTO active_symbols ({', '.join(columns)})
            VALUES %s
            ON CONFLICT (symbol)
            DO UPDATE SET
                {updates},
                last_refresh = now()
            """,
            rows,
            page_size=500,
        )

        # Delete symbols that did not pass the latest selection
        cur.execute(
            """
            DELETE FROM active_symbols
            WHERE NOT (symbol = ANY(%s))
            """,
            (df["symbol"].tolist(),)
        )

        deleted = cur.rowcount

    return deleted, len(rows)

