# cleanup_neon.py
"""
Drops the NOS and RVMS tables in Neon so the next generator run recreates them.

Needed before a regenerate: the loader only adds rows, and CREATE TABLE IF NOT
EXISTS does not add new columns to an existing table. Deletes all source events,
so it asks for confirmation. Reproducible from generate_all.py.
"""
import os

import psycopg2
from dotenv import load_dotenv

load_dotenv()

TABLES = ["ncon_nos.network_events", "ncon_rvms.recharge_events"]

conn = psycopg2.connect(
    host=os.getenv("NEON_HOST"),
    database=os.getenv("NEON_DATABASE"),
    user=os.getenv("NEON_USER"),
    password=os.getenv("NEON_PASSWORD"),
    port=int(os.getenv("NEON_PORT", 5432)),
    sslmode="require",
)
cur = conn.cursor()
if input(f"Drop {', '.join(TABLES)}? Type 'drop' to continue: ") == "drop":
    for table in TABLES:
        cur.execute(f"DROP TABLE IF EXISTS {table}")
        print(f"Dropped {table}")
    conn.commit()
else:
    print("Nothing dropped")
cur.close()
conn.close()
