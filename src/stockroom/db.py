"""Connections to the primary and the replica, and the seed step."""

from __future__ import annotations

from importlib import resources

import psycopg
from psycopg import IsolationLevel
from psycopg_pool import ConnectionPool

from .catalogue import CUSTOMERS, FLASH_SALES, PRODUCTS, load_shoppers
from .config import Settings

ISOLATION = {
    "read-committed": IsolationLevel.READ_COMMITTED,
    "repeatable-read": IsolationLevel.REPEATABLE_READ,
    "serializable": IsolationLevel.SERIALIZABLE,
}


def make_pool(dsn: str, *, name: str, max_size: int = 20) -> ConnectionPool:
    # Short timeouts, so a cut network link shows up as an error instead of a hang.
    return ConnectionPool(
        dsn,
        name=name,
        min_size=1,
        max_size=max_size,
        timeout=10,
        kwargs={"connect_timeout": 5, "application_name": f"stockroom-{name}"},
        reset=_reset_isolation,
        open=True,
    )


def _reset_isolation(conn: psycopg.Connection) -> None:
    # Checkout sets its own isolation level; put the server default back before reuse.
    conn.isolation_level = None


def seed(settings: Settings) -> dict[str, int]:
    """Drops every table on the primary and loads the seed data again."""
    schema = resources.files("stockroom").joinpath("schema.sql").read_text()
    shoppers = load_shoppers()
    with psycopg.connect(settings.primary_direct_dsn, autocommit=False) as conn:
        conn.execute(schema)
        with conn.cursor() as cur:
            cur.executemany(
                "INSERT INTO products (sku, name, description, price_cents, stock)"
                " VALUES (%s, %s, %s, %s, %s)",
                [(p.sku, p.name, p.description, p.price_cents, p.stock) for p in PRODUCTS],
            )
            cur.executemany(
                "INSERT INTO flash_sales (product_id, quantity, per_customer_limit)"
                " SELECT id, %s, %s FROM products WHERE sku = %s",
                [(f.quantity, f.per_customer_limit, f.sku) for f in FLASH_SALES],
            )
            cur.executemany(
                "INSERT INTO customers (email, name, city, province) VALUES (%s, %s, %s, %s)",
                [(c.email, c.name, c.city, c.province) for c in [*CUSTOMERS, *shoppers]],
            )
        conn.commit()
    return {
        "products": len(PRODUCTS),
        "flash_sales": len(FLASH_SALES),
        "customers": len(CUSTOMERS) + len(shoppers),
    }


def set_replica_delay(settings: Settings, seconds: float) -> str:
    """Makes the replica wait before applying each change from the primary.

    Real replicas fall behind under load or on a slow network. This makes the delay exact,
    so a lesson can show what a shopper sees while the replica is behind.
    """
    value = f"{int(seconds * 1000)}ms"
    with psycopg.connect(settings.replica_direct_dsn, autocommit=True) as conn:
        conn.execute(f"ALTER SYSTEM SET recovery_min_apply_delay = '{value}'")
        conn.execute("SELECT pg_reload_conf()")
    return value


def replication_status(settings: Settings) -> dict[str, object]:
    """How far the replica is behind the primary, in bytes of write-ahead log."""
    with psycopg.connect(settings.primary_direct_dsn, autocommit=True) as primary:
        primary_lsn = primary.execute("SELECT pg_current_wal_lsn()").fetchone()[0]
    with psycopg.connect(settings.replica_direct_dsn, autocommit=True) as replica:
        row = replica.execute(
            "SELECT pg_wal_lsn_diff(%s::pg_lsn, pg_last_wal_replay_lsn()),"
            " current_setting('recovery_min_apply_delay'),"
            " pg_last_xact_replay_timestamp()",
            (str(primary_lsn),),
        ).fetchone()
    return {
        "bytes_behind": int(row[0] or 0),
        "apply_delay": row[1],
        "last_replayed_commit": row[2].isoformat() if row[2] else None,
    }
