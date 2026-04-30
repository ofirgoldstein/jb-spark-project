"""Serving layer — the two read-side functions the tests and consumers call.

    total_revenue(d: str, h: int) -> float   # analyst query
    avg_revenue(h: int) -> float             # backend query

Both are expected to be fast — the stage-4 lesson spells out the budgets
and the split between the analyst store and the backend cache.

Config is read from `pipeline.config` so callers stay arg-less; tests set
env vars via fixtures.
"""
from __future__ import annotations

import os
import psycopg2
import redis
from pipeline.config import postgres_kwargs


def total_revenue(d: str, h: int) -> float:
    # 1. Get database connection settings
    db_config = postgres_kwargs()
    
    # 2. Open a connection to Postgres
    with psycopg2.connect(**db_config) as conn:
        with conn.cursor() as cursor:
            # 3. Write the SQL query to sum the revenue for the given day and hour
            query = """
                SELECT SUM(total_revenue) 
                FROM hourly_revenue 
                WHERE pickup_date = %s AND pickup_hour = %s
            """
            # 4. Execute the query safely to prevent SQL injection
            cursor.execute(query, (d, h))
            
            # 5. Fetch the result
            result = cursor.fetchone()[0]
            
            # 6. Return the result as a float (if no data exists, return 0.0)
            return float(result) if result is not None else 0.0


def avg_revenue(h: int) -> float:
    # 1. Get Redis connection settings directly from the environment
    redis_host = os.environ.get("REDIS_HOST", "spark-redis")
    redis_port = int(os.environ.get("REDIS_PORT", 6379))
    
    # 2. Connect to Redis
    r = redis.Redis(host=redis_host, port=redis_port)
    
    # 3. Fetch the pre-computed average for the given hour
    result = r.get(f"avg_revenue:{h}")
    
    # 4. Return the result as a float (if None, return 0.0)
    return float(result) if result is not None else 0.0