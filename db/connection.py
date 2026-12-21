from contextlib import contextmanager

import psycopg2

from core.config import settings


@contextmanager
def connect():
    """
    Yield a psycopg2 connection with autocommit off. Caller is responsible
    for committing or rolling back inside the `with` block.
    """
    conn = psycopg2.connect(settings.DATABASE_URL)
    conn.autocommit = False
    try:
        yield conn
    finally:
        conn.close()
