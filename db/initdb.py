import psycopg2
from psycopg2 import errors, sql
from psycopg2.extensions import make_dsn, parse_dsn

from core.config import settings
from db.schema import TABLES



def create_database() -> tuple[str, bool]:
    """Create the database named in DATABASE_URL if it does not exist.
    Returns (database_name, created). Requires CREATEDB or superuser."""
    target = parse_dsn(settings.DATABASE_URL)["dbname"]
    conn = psycopg2.connect(make_dsn(settings.DATABASE_URL, dbname="postgres"))
    conn.autocommit = True  # CREATE DATABASE cannot run in a transaction
    try:
        with conn.cursor() as cur:
            try:
                cur.execute(sql.SQL("CREATE DATABASE {};").format(sql.Identifier(target)))
                return target, True
            except errors.DuplicateDatabase:
                return target, False
    finally:
        conn.close()


def create_schema(conn) -> dict[str, bool]:
    """Create all tables if missing. Returns {table: True if created now}.
    Safe to call every run. Caller commits."""
    result: dict[str, bool] = {}
    with conn.cursor() as cur:
        for name, ddl in TABLES.items():
            cur.execute("SELECT to_regclass(%s) IS NOT NULL;", (name,))
            existed = cur.fetchone()[0]
            cur.execute(ddl)
            result[name] = not existed
    return result