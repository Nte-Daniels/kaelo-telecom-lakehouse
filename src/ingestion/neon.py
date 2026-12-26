"""Reads records from the Neon source databases (NOS and RVMS)."""
import os
from datetime import datetime, timedelta

import psycopg2
from dotenv import load_dotenv

load_dotenv()


def fetch(sql, params=()):
    """Rows as dicts."""
    conn = psycopg2.connect(
        host=os.getenv("NEON_HOST"),
        database=os.getenv("NEON_DATABASE"),
        user=os.getenv("NEON_USER"),
        password=os.getenv("NEON_PASSWORD"),
        port=int(os.getenv("NEON_PORT", 5432)),
        sslmode="require",
        connect_timeout=30,
    )
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            columns = [c[0] for c in cur.description]
            return [dict(zip(columns, row)) for row in cur.fetchall()]
    finally:
        conn.close()


def fetch_day(sql, day):
    """The query takes the start and end of the day as its two parameters."""
    start = datetime.combine(day, datetime.min.time())
    return fetch(sql, (start, start + timedelta(days=1)))
