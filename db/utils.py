import math
from typing import Any
import pandas as pd
from typing import NamedTuple

class Column(NamedTuple):
    name: str
    data_type: str
    nullable: bool
    has_default: bool


def clean(v: Any) -> Any:
    """Convert NaN/NaT/numpy scalars to plain Python values psycopg2 can adapt."""
    if v is None or v is pd.NaT:
        return None
    if isinstance(v, float) and math.isnan(v):
        return None
    if hasattr(v, "item"):  # numpy scalar -> python
        v = v.item()
        if isinstance(v, float) and math.isnan(v):
            return None
    return v

# Let db codes check which columns exist and their types, so we can adapt values accordingly. 
def table_schema(conn, table: str) -> list[Column]:
    """Columns of a table in table order. Raises if the table doesn't exist."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT column_name, data_type, is_nullable = 'YES', column_default IS NOT NULL
              FROM information_schema.columns
             WHERE table_schema = current_schema() AND table_name = %s
             ORDER BY ordinal_position;
            """,
            (table,),
        )
        cols = [Column(*row) for row in cur.fetchall()]
    if not cols:
        raise ValueError(f"table '{table}' does not exist")
    return cols
