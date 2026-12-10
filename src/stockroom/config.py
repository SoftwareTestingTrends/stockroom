"""Stockroom's settings.

Every setting comes from an environment variable starting with STOCKROOM_, or from a `.env`
file in the folder you run Stockroom from. The defaults reproduce the course's bugs on
purpose: each lesson shows a bug first, then changes one setting to fix it.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, fields
from pathlib import Path

STOCK_UPDATES = ("read-then-write", "atomic")
ISOLATION_LEVELS = ("read-committed", "repeatable-read", "serializable")
READ_SOURCES = ("replica", "primary")


@dataclass(frozen=True)
class Settings:
    # Where the store finds everything. The store reaches the databases and the payment
    # service through Toxiproxy (ports 6432, 6433, 7001) so lessons can break those links.
    primary_dsn: str = "postgresql://stockroom:stockroom@localhost:6432/stockroom"
    replica_dsn: str = "postgresql://stockroom:stockroom@localhost:6433/stockroom"
    # Direct routes that skip Toxiproxy, for setup commands and side-by-side sessions.
    primary_direct_dsn: str = "postgresql://stockroom:stockroom@localhost:15432/stockroom"
    replica_direct_dsn: str = "postgresql://stockroom:stockroom@localhost:15433/stockroom"
    payments_url: str = "http://localhost:7001"
    payments_direct_url: str = "http://localhost:8001"
    kafka_bootstrap: str = "localhost:19092"
    toxiproxy_url: str = "http://localhost:8474"
    data_dir: str = "var"

    # How checkout changes a product's stock count.
    #   read-then-write: read the count, work out the new count in Python, write it back
    #   atomic:          let the database subtract in one statement
    stock_update: str = "read-then-write"
    # The isolation level of the checkout transaction.
    isolation: str = "read-committed"
    # How many times checkout reruns a transaction the database aborted to keep it serializable.
    serialization_retries: int = 3
    # A pause, in milliseconds, between checkout reading the stock and acting on it. Real
    # checkouts pause there too (fraud checks, slow queries); this makes the gap visible.
    checkout_pause_ms: int = 0

    # Calls to the payment service.
    payment_timeout_s: float = 2.0
    payment_retries: int = 1
    idempotency_keys: bool = False

    # Where the "My orders" page reads from.
    my_orders_from: str = "replica"

    @property
    def data_path(self) -> Path:
        return Path(self.data_dir)

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> Settings:
        env = dict(os.environ if env is None else env)
        _load_dotenv(env)
        values: dict[str, object] = {}
        for f in fields(cls):
            raw = env.get(f"STOCKROOM_{f.name.upper()}")
            if raw is None:
                continue
            values[f.name] = _parse(f.name, raw, f.type)
        settings = cls(**values)
        settings.check()
        return settings

    def check(self) -> None:
        _check_choice("stock_update", self.stock_update, STOCK_UPDATES)
        _check_choice("isolation", self.isolation, ISOLATION_LEVELS)
        _check_choice("my_orders_from", self.my_orders_from, READ_SOURCES)
        if self.payment_retries < 0 or self.serialization_retries < 0:
            raise ValueError("retry counts can't be negative")

    def describe(self) -> dict[str, object]:
        """The settings a lesson might change, for status pages and logs."""
        return {
            "stock_update": self.stock_update,
            "isolation": self.isolation,
            "checkout_pause_ms": self.checkout_pause_ms,
            "payment_timeout_s": self.payment_timeout_s,
            "payment_retries": self.payment_retries,
            "idempotency_keys": self.idempotency_keys,
            "my_orders_from": self.my_orders_from,
        }


def _load_dotenv(env: dict[str, str], path: Path = Path(".env")) -> None:
    """Adds KEY=value lines from .env, without overriding variables that are already set."""
    if not path.exists():
        return
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        env.setdefault(key.strip(), value.strip().strip('"').strip("'"))


def _parse(name: str, raw: str, type_name: object) -> object:
    type_name = str(type_name)
    if type_name == "bool":
        if raw.lower() in ("1", "true", "yes", "on"):
            return True
        if raw.lower() in ("0", "false", "no", "off"):
            return False
        raise ValueError(f"STOCKROOM_{name.upper()} must be on or off, not {raw!r}")
    if type_name == "int":
        return int(raw)
    if type_name == "float":
        return float(raw)
    return raw


def _check_choice(name: str, value: str, choices: tuple[str, ...]) -> None:
    if value not in choices:
        raise ValueError(
            f"STOCKROOM_{name.upper()} must be one of {', '.join(choices)}, not {value!r}"
        )
