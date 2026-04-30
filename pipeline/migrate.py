"""Student-owned database migration.

Contract (do not rename the function or change the signature):

    migrate(pg_kwargs: dict) -> None

Called once before the ETL runs — from `pytest` (session setup) and from
`scripts/producer.py start`. Must be idempotent: running it twice in a row
must leave the schema in the same shape.

Implementation is free: plain SQL via psycopg2, alembic, or any migration
framework. The contract is purely the end state — after `migrate()` returns,
`run_etl` must be able to UPSERT per-(day, hour) revenue aggregates and
`total_revenue(d, h)` must return in ≤ 1s.

Redis has no schema, so it's not plumbed here — see `pipeline/reset.py` for
the wipe-side counterpart that touches both stores.
"""
from __future__ import annotations

import psycopg2
from contextlib import closing

def migrate(pg_kwargs: dict) -> None:
    # Use contextlib.closing to automatically close the connection when done
    with closing(psycopg2.connect(**pg_kwargs)) as conn:
        with conn.cursor() as cur:
            # 1. Added NUMERIC(10,2) for financial data
            # 2. PK creates an automatic index optimizing queries by date & hour
            cur.execute("""
                CREATE TABLE IF NOT EXISTS hourly_revenue (
                    pickup_date DATE,
                    pickup_hour INTEGER,
                    pickup_zone INTEGER,
                    total_revenue NUMERIC(10, 2),
                    PRIMARY KEY (pickup_date, pickup_hour, pickup_zone)
                );
            """)
            conn.commit()
            
    print("Migration: Table 'hourly_revenue' is ready.")