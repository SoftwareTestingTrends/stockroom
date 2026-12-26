"""The `stockroom` command. Run `uv run stockroom --help` for the list."""

from __future__ import annotations

import argparse
import json
import logging
import signal
import subprocess
import sys
import time

import httpx
import psycopg

from .config import Settings


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="stockroom", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("store", help="run the store (shop pages, dashboard, API) on port 8000")
    p.add_argument("--port", type=int, default=8000)
    p = sub.add_parser("payments", help="run the payment service on port 8001")
    p.add_argument("--port", type=int, default=8001)
    p = sub.add_parser("worker", help="run the worker that updates search and the dashboard")
    p.add_argument("--role", choices=["all", "search", "analytics"], default="all")
    sub.add_parser("run", help="run the store, the payment service and the worker together")
    sub.add_parser("seed", help="reset every database to the seed data (starts a fresh sale)")
    sub.add_parser("reindex", help="rebuild the search index from the orders database")
    sub.add_parser("status", help="show settings, what's running and how far the replica is behind")

    p = sub.add_parser("flash-sale", help="send many shoppers to checkout at the same moment")
    p.add_argument("--sku", default="PARKA-NL")
    p.add_argument("--shoppers", type=int, default=50)
    p.add_argument("--quantity", type=int, default=1)
    p.add_argument("--same-customer", metavar="EMAIL", help="every checkout uses this customer")

    p = sub.add_parser("replica-delay", help="make the replica apply changes N seconds late")
    p.add_argument("seconds", type=float)

    p = sub.add_parser("fault", help="break or repair a network link (primary, replica, payments)")
    fsub = p.add_subparsers(dest="action", required=True)
    f = fsub.add_parser("latency", help="delay every response on a link")
    f.add_argument("link")
    f.add_argument("ms", type=int)
    f.add_argument("--jitter", type=int, default=0)
    f.add_argument("--toxicity", type=float, default=1.0, help="share of connections affected")
    f = fsub.add_parser("cut", help="cut a link")
    f.add_argument("link")
    f = fsub.add_parser("restore", help="restore a cut link")
    f.add_argument("link")
    fsub.add_parser("reset", help="remove every fault")
    fsub.add_parser("list", help="show the links and their faults")

    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(name)s: %(message)s", datefmt="%H:%M:%S"
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)
    settings = Settings.from_env()
    COMMANDS[args.command](settings, args)


# ---------------------------------------------------------------------------


def cmd_store(settings: Settings, args) -> None:
    import uvicorn

    from .web import create_store_app

    uvicorn.run(create_store_app(settings), host="127.0.0.1", port=args.port, access_log=False)


def cmd_payments(settings: Settings, args) -> None:
    import uvicorn

    from .payments import create_payments_app

    # 0.0.0.0 so Toxiproxy, inside Docker, can reach it.
    uvicorn.run(
        create_payments_app(settings.data_path), host="0.0.0.0", port=args.port, access_log=False
    )


def cmd_worker(settings: Settings, args) -> None:
    from .worker import run

    run(settings, ["search", "analytics"] if args.role == "all" else [args.role])


def cmd_run(settings: Settings, _args) -> None:
    procs = [
        subprocess.Popen([sys.executable, "-m", "stockroom.cli", name])
        for name in ("payments", "worker", "store")
    ]
    print("Stockroom is starting: shop at http://localhost:8000 (Ctrl-C stops everything)")
    try:
        while all(p.poll() is None for p in procs):
            time.sleep(0.5)
    except KeyboardInterrupt:
        pass
    finally:
        # A second Ctrl-C while the services stop shouldn't print a traceback.
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        for p in procs:
            if p.poll() is None:
                p.send_signal(signal.SIGINT)
        for p in procs:
            try:
                p.wait(10)
            except subprocess.TimeoutExpired:
                p.kill()


def cmd_seed(settings: Settings, _args) -> None:
    from .db import seed
    from .derived import SalesLedger
    from .events import delete_consumer_groups, reset_topic
    from .worker import GROUPS, mark_seeded

    reset_topic(settings.kafka_bootstrap)
    delete_consumer_groups(settings.kafka_bootstrap, list(GROUPS.values()))
    counts = seed(settings)
    reindexed = _reindex(settings)
    SalesLedger(settings.data_path / "analytics.db").clear()
    _clear_payments(settings)
    mark_seeded(settings.data_path)  # tells a running worker to start again on the new topic
    print(
        f"Seeded {counts['products']} products, {counts['flash_sales']} flash sale and"
        f" {counts['customers']} customers. Search index rebuilt ({reindexed} products)."
        " Order events, dashboard sales and payment charges cleared."
    )


def cmd_reindex(settings: Settings, _args) -> None:
    print(f"Search index rebuilt from the orders database: {_reindex(settings)} products.")


def cmd_flash_sale(settings: Settings, args) -> None:
    from .flash_sale import run_flash_sale

    report = run_flash_sale(
        settings,
        sku=args.sku,
        shoppers=args.shoppers,
        quantity=args.quantity,
        same_customer=args.same_customer,
    )
    print("\n".join(report.lines()))


def cmd_replica_delay(settings: Settings, args) -> None:
    from .db import set_replica_delay

    value = set_replica_delay(settings, args.seconds)
    print(f"The replica now applies each change {value} after the primary commits it.")


def cmd_fault(settings: Settings, args) -> None:
    from .faults import Faults

    faults = Faults(settings.toxiproxy_url)
    if args.action == "latency":
        faults.add_latency(args.link, args.ms, args.jitter, args.toxicity)
        print(f"Added {args.ms} ms of delay to every response on the {args.link} link.")
    elif args.action == "cut":
        faults.cut(args.link)
        print(f"Cut the {args.link} link.")
    elif args.action == "restore":
        faults.restore(args.link)
        print(f"Restored the {args.link} link.")
    elif args.action == "reset":
        faults.reset()
        print("Removed every fault.")
    else:
        for name, proxy in faults.links().items():
            toxics = ", ".join(_describe_toxic(t) for t in proxy["toxics"]) or "no faults"
            state = "up" if proxy["enabled"] else "CUT"
            print(
                f"{name:9s} {proxy['listen']:>14s} -> {proxy['upstream']:28s} {state:4s} {toxics}"
            )


def cmd_status(settings: Settings, _args) -> None:
    from .db import replication_status

    print("Settings:")
    for key, value in settings.describe().items():
        print(f"  {key:20s} {value}")
    print("Services:")
    for name, check in [
        ("store", lambda: httpx.get("http://localhost:8000/api/settings", timeout=2)),
        ("payments", lambda: httpx.get(f"{settings.payments_direct_url}/health", timeout=2)),
        (
            "primary",
            lambda: psycopg.connect(settings.primary_direct_dsn, connect_timeout=2).close(),
        ),
        (
            "replica",
            lambda: psycopg.connect(settings.replica_direct_dsn, connect_timeout=2).close(),
        ),
        ("toxiproxy", lambda: httpx.get(f"{settings.toxiproxy_url}/version", timeout=2)),
    ]:
        try:
            check()
            print(f"  {name:20s} running")
        except Exception as exc:  # noqa: BLE001 - any failure means "not reachable"
            print(f"  {name:20s} not reachable ({type(exc).__name__})")
    try:
        print("Replica:", json.dumps(replication_status(settings)))
    except psycopg.Error as exc:
        print("Replica: unknown", exc)


# ---------------------------------------------------------------------------


def _reindex(settings: Settings) -> int:
    from .derived import SearchIndex

    with psycopg.connect(settings.primary_direct_dsn) as conn:
        rows = conn.execute(
            "SELECT p.sku, p.name, p.description, p.price_cents,"
            " CASE WHEN f.quantity IS NULL THEN p.stock ELSE f.quantity - ("
            "   SELECT COALESCE(SUM(oi.quantity), 0) FROM order_items oi"
            "   JOIN orders o ON o.id = oi.order_id"
            "   WHERE oi.product_id = p.id AND o.status <> 'payment_failed') END"
            " FROM products p LEFT JOIN flash_sales f ON f.product_id = p.id"
        ).fetchall()
    keys = ("sku", "name", "description", "price_cents", "units_left")
    return SearchIndex(settings.data_path / "search.db").rebuild(
        [dict(zip(keys, r, strict=True)) for r in rows]
    )


def _clear_payments(settings: Settings) -> None:
    try:
        httpx.delete(f"{settings.payments_direct_url}/charges", timeout=5).raise_for_status()
    except httpx.HTTPError:
        # The payment service isn't running; clear its file directly.
        from .payments import ChargeBook

        ChargeBook(settings.data_path / "payments.db").clear()


def _describe_toxic(toxic: dict) -> str:
    attrs = toxic.get("attributes", {})
    if toxic["type"] == "latency":
        return f"latency {attrs.get('latency')} ms (toxicity {toxic.get('toxicity', 1)})"
    return toxic["type"]


COMMANDS = {
    "store": cmd_store,
    "payments": cmd_payments,
    "worker": cmd_worker,
    "run": cmd_run,
    "seed": cmd_seed,
    "reindex": cmd_reindex,
    "status": cmd_status,
    "flash-sale": cmd_flash_sale,
    "replica-delay": cmd_replica_delay,
    "fault": cmd_fault,
}


if __name__ == "__main__":
    main()
