# Stockroom

Stockroom is a small, fictional Canadian online store that runs flash sales. It's the demo app for the course *System Design Explained*. Shoppers browse winter gear, search, buy and pay. Staff watch a sales dashboard. Prices are in Canadian dollars.

Stockroom is built to break in the ways real systems break: two shoppers buying the last item, a page that reads from a copy of the database that's behind, a payment retry that charges twice, and a dashboard that disagrees with the orders. Each bug can be switched off with one setting, so you can see the bug first and the fix second.

All customers, products and orders are made up. Email addresses use example.com.

## What's inside

```
              shoppers and staff (browser, or the JSON API)
                                 │
                       ┌─────────▼─────────┐
                       │   store  :8000    │  shop pages, checkout, dashboard
                       └─┬──────┬───────┬──┘
           through Toxiproxy (lessons add delays and cut links here)
                         │      │       │
        primary :6432 ◄──┘      │       └──► payments :7001 ──► payment service :8001
        replica :6433 ◄─────────┘                                (its own SQLite file)
                         │
             postgres-primary ──streaming replication──► postgres-replica
                         │
          after payment, the store publishes order_paid ──► Redpanda topic "orders"
                                                              │
                                                     worker ◄─┘
                                          ├─ search-index group  → search index (SQLite FTS5)
                                          └─ sales-dashboard group → sales ledger (SQLite)
```

| Part | What it is | Where |
|---|---|---|
| Primary database | Postgres 17. The system of record: products, flash sale, customers, orders | Docker, port 15432 direct, 6432 through Toxiproxy |
| Replica | A read-only copy kept up to date by streaming replication. "My orders" reads from it | Docker, port 15433 direct, 6433 through Toxiproxy |
| Message broker | Redpanda, which speaks Kafka's protocol. Carries `order_paid` events | Docker, port 19092 |
| Toxiproxy | Sits between the store and the databases and payment service, so you can add delays and cut links | Docker, control API on 8474 |
| Store | Shop pages, checkout and the JSON API (FastAPI) | your computer, port 8000 |
| Payment service | A fake card payment provider with its own database. Supports idempotency keys | your computer, port 8001 |
| Worker | Reads order events and updates the search index and the sales dashboard | your computer |

## What you need

- **Docker Desktop** (or Docker Engine with Compose on Linux).
- **uv** ([install](https://docs.astral.sh/uv/getting-started/installation/)), which installs Python 3.12 and the dependencies.
- Free ports: 8000, 8001, 6432, 6433, 7001, 8474, 15432, 15433 and 19092.

## Quick start

```bash
make install   # Python and dependencies
make up        # databases, broker and Toxiproxy in Docker
make seed      # load the products and start a fresh flash sale
make run       # store, payment service and worker; Ctrl-C stops them
```

Open http://localhost:8000. Pick a shopper in the top-right corner, then buy something.

In a second terminal:

```bash
uv run stockroom status                       # settings, what's running, replica lag
uv run stockroom flash-sale --shoppers 50     # 50 shoppers try to buy the 20 parkas at once
```

`make down` stops the Docker services and keeps their data. `make reset` deletes it.

## Commands

| Command | What it does |
|---|---|
| `uv run stockroom run` | Runs the store, the payment service and the worker together |
| `uv run stockroom seed` | Resets every store to the seed data: database, search index, dashboard, payments and the order events |
| `uv run stockroom flash-sale [--sku SKU] [--shoppers N] [--same-customer EMAIL]` | Sends N shoppers to checkout at the same moment and reports what was sold |
| `uv run stockroom replica-delay SECONDS` | Makes the replica apply every change SECONDS late (0 turns it off) |
| `uv run stockroom fault latency LINK MS` | Delays every response on a link: `primary`, `replica` or `payments` |
| `uv run stockroom fault cut LINK` / `restore LINK` | Cuts a link, or restores it |
| `uv run stockroom fault list` / `reset` | Shows the links and their faults, or removes every fault |
| `uv run stockroom reindex` | Rebuilds the search index from the orders database |
| `uv run stockroom status` | Shows settings, what's running and how far the replica is behind |

## Settings

Set these as environment variables, or put them in a `.env` file in this folder (see `.env.example`). Restart `make run` after a change. The defaults reproduce the bugs.

| Variable | Default | Choices | What it changes |
|---|---|---|---|
| `STOCKROOM_STOCK_UPDATE` | `read-then-write` | `read-then-write`, `atomic` | How checkout lowers a product's stock count |
| `STOCKROOM_ISOLATION` | `read-committed` | `read-committed`, `repeatable-read`, `serializable` | The isolation level of the checkout transaction |
| `STOCKROOM_SERIALIZATION_RETRIES` | `3` | a number | How often checkout reruns a transaction the database aborted |
| `STOCKROOM_CHECKOUT_PAUSE_MS` | `0` | milliseconds | A pause between reading the stock and acting on it, to widen the race |
| `STOCKROOM_PAYMENT_TIMEOUT_S` | `2.0` | seconds | How long the store waits for the payment service |
| `STOCKROOM_PAYMENT_RETRIES` | `1` | a number | How often the store retries a payment that timed out |
| `STOCKROOM_IDEMPOTENCY_KEYS` | `off` | `on`, `off` | Whether payment requests carry an idempotency key |
| `STOCKROOM_MY_ORDERS_FROM` | `replica` | `replica`, `primary` | Which database the "My orders" page reads |

## Known weaknesses (deliberate)

These are teaching material. Don't fix them in the code; the settings above switch each one off.

| Weakness | How to see it | Fix |
|---|---|---|
| **Lost updates on stock counts.** Checkout reads the count, subtracts in Python and writes the result back, so two checkouts that read the same count lose a sale | Run a flash sale on `BLANKET-STRIPE` (8 in stock) with `STOCKROOM_CHECKOUT_PAUSE_MS=200` | `STOCKROOM_STOCK_UPDATE=atomic`, or `STOCKROOM_ISOLATION=repeatable-read` |
| **Write skew on the flash sale.** Checkout counts the parkas already ordered, then inserts a new order. Two checkouts can both see one parka left | `uv run stockroom flash-sale --shoppers 50` oversold the 20 parkas by 2 in a run with no pause | `STOCKROOM_ISOLATION=serializable` (raise `STOCKROOM_SERIALIZATION_RETRIES` for big sales) |
| **The one-per-customer limit can be beaten.** The same check-then-insert pattern | `--same-customer maya.tremblay@example.com` with a pause | `STOCKROOM_ISOLATION=serializable` |
| **"My orders" reads from the replica.** A shopper can pay and then see no orders | `uv run stockroom replica-delay 3`, then buy something in the browser | `STOCKROOM_MY_ORDERS_FROM=primary` |
| **Payment retries without an idempotency key.** A timeout doesn't mean the charge failed, so a retry can charge twice | `uv run stockroom fault latency payments 2500`, then buy something | `STOCKROOM_IDEMPOTENCY_KEYS=on` |
| **Order events are sent after the database commit.** If the broker is down, the order is paid but the event is lost, and nothing sends it again. Search and the dashboard drift from the orders | `docker compose stop redpanda`, buy something, start it again, open the dashboard | Not switchable yet: a later lesson adds it |
| **The dashboard adds every event it reads.** An event read twice is counted twice | (A later lesson replays events) | Not switchable yet |

## Tests

```bash
make test               # unit tests, no Docker needed
make test-integration   # reproduces each weakness above, then checks its fix (needs `make up`)
make lint
```

The integration tests reseed the database, so don't run them in the middle of a lesson you want to keep.

## Licence

MIT. See `LICENSE`.
