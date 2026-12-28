"""End-to-end check of the Shopify integration without a store: real receiver, Kafka, Spark, lake, PostgreSQL and
dbt; the store itself is played by the tests' stand-in, and webhooks are signed here with a throw-away secret.

It proves NexusFlow's side only. Nothing here talks to Shopify, and a pass does not mean that a real store works.
All simulated records go to a separate data directory, never to the platform's own:

    python -m nexusflow.stack down                      # the check uses the same ports
    python scripts/verify_shopify.py --data-dir <empty or earlier directory> [--cloudflared <path>]

With --cloudflared, webhooks travel over the internet through a temporary public address that reaches nothing but
the webhook receiver; the address stops working when the check ends.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import hmac
import json
import os
import re
import secrets
import statistics
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
SHOP = "dev-shop.myshopify.com"
SECRET = secrets.token_hex(16)
PERSONAL = ("ann@example.org", "Ann", "Berg", "Road 1", "Lund", "+46 1")
results: list[dict[str, Any]] = []


def check(name: str, ok: bool, detail: Any = "") -> None:
    results.append({"check": name, "ok": bool(ok), "detail": detail})
    print(f"{'ok  ' if ok else 'FAIL'} {name}  {detail}", flush=True)


def stack(*args: str) -> None:
    subprocess.run([sys.executable, "-m", "nexusflow.stack", *args], cwd=ROOT, check=True)


def iso(t: datetime) -> str:
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def deliver(base: str, topic: str, payload: dict[str, Any], ident: str, *, secret: str = SECRET, shop: str = SHOP):
    body = json.dumps(payload).encode()
    signature = base64.b64encode(hmac.new(secret.encode(), body, hashlib.sha256).digest()).decode()
    req = urllib.request.Request(f"{base}/api/v1/ingest/shopify", data=body, headers={
        "Content-Type": "application/json", "User-Agent": "nexusflow-verification", "X-Shopify-Topic": topic,
        "X-Shopify-Webhook-Id": ident, "X-Shopify-Hmac-Sha256": signature, "X-Shopify-Shop-Domain": shop,
        "X-Shopify-API-Version": "2026-10", "X-Shopify-Triggered-At": iso(datetime.now(UTC)),
    })  # fmt: skip
    started = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, time.perf_counter() - started
    except urllib.error.HTTPError as exc:
        return exc.code, time.perf_counter() - started


def open_tunnel(exe: str, port: int) -> tuple[subprocess.Popen, str]:
    proc = subprocess.Popen(
        [exe, "tunnel", "--no-autoupdate", "--url", f"http://127.0.0.1:{port}"],
        stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True, encoding="utf-8", errors="replace",
    )  # fmt: skip
    assert proc.stderr
    pipe = proc.stderr
    url = ""
    for line in proc.stderr:
        if m := re.search(r"https://[a-z0-9-]+\.trycloudflare\.com", line):
            url = m.group(0)
        if url and "Registered tunnel connection" in line:
            break
    if not url:
        raise SystemExit("the tunnel did not start")
    import threading

    threading.Thread(target=lambda: [None for _ in pipe], daemon=True).start()  # keep its pipe empty
    return proc, url


def wait(what: str, ready, timeout: float = 240) -> bool:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if ready():
            return True
        time.sleep(3)
    print(f"timed out waiting for {what}")
    return False


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--data-dir", type=Path, required=True)
    p.add_argument("--cloudflared")
    args = p.parse_args()
    from nexusflow.config import get_settings

    own = get_settings().data_dir.resolve()
    if args.data_dir.resolve() == own:
        raise SystemExit("simulated records must not enter the platform's data; choose another --data-dir")
    if get_settings().shopify_store_domain:
        print("note: the configured store is not contacted; this check uses its own stand-in")
    os.environ.update(NEXUSFLOW_DATA_DIR=str(args.data_dir.resolve()), SHOPIFY_STORE_DOMAIN=SHOP,
                      SHOPIFY_CLIENT_ID="app-id", SHOPIFY_CLIENT_SECRET=SECRET, SHOPIFY_ACCESS_TOKEN="",
                      STREAM_TRIGGER="10 seconds")  # fmt: skip
    get_settings.cache_clear()
    s = get_settings()
    stack("init")
    stack("up", "postgres", "kafka", "webhook-receiver", "spark-streaming")
    tunnel = None
    try:
        local = f"http://127.0.0.1:{s.receiver_port}"
        base = local
        if args.cloudflared:
            tunnel, base = open_tunnel(args.cloudflared, s.receiver_port)
            wait("the tunnel's DNS name", lambda: reachable(f"{base}/healthz"), 90)
        run_checks(s, local, base)
    finally:
        if tunnel:
            tunnel.kill()
        stack("down")
    failed = [r for r in results if not r["ok"]]
    out = args.data_dir / "shopify-verification.json"
    out.write_text(json.dumps({"finished_at": iso(datetime.now(UTC)), "tunnel": bool(args.cloudflared),
                               "store": "local stand-in", "results": results}, indent=2, default=str))  # fmt: skip
    print(f"{len(results) - len(failed)}/{len(results)} checks passed; {out}")
    return 1 if failed else 0


def status_of(url: str) -> int:
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "nexusflow"}), timeout=10) as r:
            return r.status
    except urllib.error.HTTPError as exc:
        return exc.code
    except OSError:
        return 0


def reachable(url: str) -> bool:
    return status_of(url) == 200


def run_checks(s: Any, local: str, base: str) -> None:
    import psycopg

    from nexusflow import lake
    from nexusflow.connectors.base import SourceError, State, run
    from nexusflow.connectors.shopify import deliveries, sync
    from nexusflow.connectors.shopify.client import Client
    from nexusflow.kafka.producer import EventProducer
    from nexusflow.kafka.topics import ensure_topics
    from tests.unit import test_shopify as standin

    ensure_topics(s.kafka_bootstrap, s.kafka_topic_partitions)
    now = datetime.now(UTC).replace(microsecond=0)
    base_id = int(now.timestamp())  # new orders each run, so an earlier directory can be reused
    since, until = now - timedelta(days=30), now + timedelta(minutes=30)

    def node(i: int, **kw: Any) -> dict[str, Any]:
        day = iso(now - timedelta(days=2))
        n = standin.order_node(i, name=f"#{i}", createdAt=day, updatedAt=day, **kw)
        for j, t in enumerate(n["transactions"]):
            t |= {"id": f"gid://shopify/OrderTransaction/{i * 10 + j}", "createdAt": day, "processedAt": day}
        for j, r in enumerate(n["refunds"]):
            r |= {"id": f"gid://shopify/Refund/{i * 10 + j}", "createdAt": day, "processedAt": day}
        return n

    history = [node(base_id), node(base_id + 1, refunds=[])]
    standin.SECRET = SECRET
    shop = standin.FakeShopify()

    def orders(v: dict[str, Any]) -> dict[str, Any]:
        if v.get("after"):
            return {"orders": standin.page(history[1:])}
        return {"orders": standin.page(history[:1], "p2")}

    shop.handlers = {**standin.catalogue(), "Orders": orders, "Shop": lambda v: standin.SHOP}
    client = Client(s, base_url=shop.url, sleep=lambda _: None)
    producer = EventProducer(s.kafka_bootstrap, client_id="shopify-verification")
    state = State(s.warehouse_dsn, sync.Backfill.name, "batch")

    # --- history, interrupted after the first page of orders
    real_orders = shop.handlers["Orders"]
    outage: tuple[int, dict[str, Any], dict[str, str]] = (503, {"errors": "maintenance"}, {})

    def one_page_then_outage(v: dict[str, Any]) -> dict[str, Any]:
        if not v.get("after"):
            shop.script += [outage] * 40
        return real_orders(v)

    shop.handlers["Orders"] = one_page_then_outage
    salt = s.pseudonym_salt()
    try:
        run(sync.Backfill(client, since, until, salt), producer, state, max_failures=1)
        check("an outage interrupts the backfill", False, "it finished")
    except SourceError as exc:
        check("an outage interrupts the backfill", True, str(exc))
    shop.script.clear()
    shop.handlers["Orders"] = real_orders
    shop.calls.clear()
    run(sync.Backfill(client, since, until, salt), producer, state, max_failures=1)
    reread = [v.get("after") for n, v in shop.calls if n == "Orders"]
    check("it resumes at the failed page", reread == ["p2"], f"pages of orders read again: {reread}")

    # --- webhooks
    live = base_id + 100
    at = iso(now)
    base_item: dict[str, Any] = standin.ORDER["line_items"][0]  # type: ignore[index]
    order: dict[str, Any] = {**standin.ORDER, "id": live, "name": f"#{live}", "created_at": at, "updated_at": at,
             "line_items": [{**base_item, "id": live}]}  # fmt: skip
    paid: dict[str, Any] = {"id": live, "order_id": live, "kind": "sale", "status": "success", "amount": "300.00",
            "currency": "SEK", "gateway": "bogus", "test": True, "processed_at": at}  # fmt: skip
    refund = {"id": live, "order_id": live, "processed_at": at, "transactions": [
        {"kind": "refund", "status": "success", "amount": "100.00", "currency": "SEK", "test": True}]}  # fmt: skip
    stock = {"inventory_item_id": 900, "location_id": 3, "available": 4, "updated_at": at}
    sent: list[tuple[str, dict[str, Any]]] = [
        ("orders/create", order), ("order_transactions/create", paid), ("refunds/create", refund),
        ("inventory_levels/update", stock)]  # fmt: skip
    answers = [deliver(base, t, body, f"{live}-{t}") for t, body in sent]
    how = "through the public tunnel" if base != local else "on this machine"
    check(f"signed webhooks are accepted {how}", all(a == 200 for a, _ in answers), [a for a, _ in answers])
    repeats = [deliver(base, *sent[0], f"{live}-orders/create") for _ in range(20)]
    times = sorted(t for _, t in repeats)
    took = f"median {statistics.median(times) * 1000:.0f} ms, slowest {times[-1] * 1000:.0f} ms"
    check("repeated deliveries are answered 200", all(a == 200 for a, _ in repeats), f"{took}; Shopify allows 5000")
    check("a forged signature is refused", deliver(base, *sent[0], f"{live}-forged", secret="wrong")[0] == 401)
    check("another shop is refused", deliver(base, *sent[0], f"{live}-other", shop="other.myshopify.com")[0] == 403)
    exposed = {path: status_of(base + path) for path in ("/docs", "/openapi.json", "/api/v1/sources", "/metrics", "/")}
    check("nothing else is reachable at the public address", all(c == 404 for c in exposed.values()), exposed)

    # --- Kafka outage: Shopify is asked to retry, and its retry succeeds
    stack("down", "kafka")
    lines = [{**base_item, "id": live + 1}]
    late = {**order, "id": live + 1, "name": f"#{live + 1}", "line_items": lines}
    during = deliver(local, "orders/create", late, f"{live}-outage")
    stack("up", "kafka")
    retried = (0, 0.0)
    for _ in range(10):
        retried = deliver(base, "orders/create", late, f"{live}-outage")
        if retried[0] == 200:
            break
        time.sleep(5)
    check("Kafka down: refused in time, accepted on retry", during[0] == 503 and during[1] < 5 and retried[0] == 200,
          f"{during[0]} after {during[1]:.1f} s, then {retried[0]}")  # fmt: skip

    # --- through Spark to the warehouse
    def silver() -> list[dict[str, Any]]:
        t = lake.read_table("silver", "events", columns=["event_id", "event_type", "order_id", "source"])
        return [r for r in t.to_pylist() if r["source"] == "shopify"] if t.num_rows else []

    want = {f"shopify:{i}" for i in (base_id, base_id + 1, live, live + 1)}
    wait("Spark", lambda: {r["order_id"] for r in silver() if r["event_type"] == "order_created"} >= want)
    rows = [r for r in silver() if r["order_id"] in want]
    check("Spark wrote every order to Silver", {r["order_id"] for r in rows} == want, f"{len(rows)} events")
    ids = [r["event_id"] for r in rows]
    check("each event is in Silver once", len(ids) == len(set(ids)), f"{len(ids)} events, {len(set(ids))} ids")
    wait("Bronze", lambda: raw_payloads(lake) >= 3)
    text = "\n".join(lake.read_table("bronze", "events", columns=["value"])["value"].to_pylist())
    clean = not any(w in text for w in PERSONAL)
    check("Bronze holds the payloads, without personal data", f"{live}" in text and clean, raw_payloads(lake))

    def warehouse() -> None:
        subprocess.run([sys.executable, "-m", "nexusflow.warehouse.load"], cwd=ROOT, check=True, capture_output=True)
        subprocess.run([sys.executable, "-m", "nexusflow.warehouse.dbt", "build"], cwd=ROOT, check=True,
                       capture_output=True)  # fmt: skip

    warehouse()
    missed = node(base_id + 2, refunds=[])
    history.append(missed)  # its webhook never came
    with psycopg.connect(s.warehouse_dsn, autocommit=True) as conn:
        found = sync.reconcile(client, conn, producer, since, until, salt=salt)
        again = deliveries.replay(conn, producer, salt, webhook_id=f"{live}-orders/create", unpublished_only=False)
    check("reconciliation finds the order whose webhook was lost", found["events_missing_and_published"] > 0, found)
    check("a stored delivery can be replayed", again["published"] == 1, again)
    want.add(f"shopify:{base_id + 2}")
    wait("Spark", lambda: {r["order_id"] for r in silver() if r["event_type"] == "order_created"} >= want)
    time.sleep(15)  # the payment of the recovered order may be one micro-batch behind
    warehouse()
    with psycopg.connect(s.warehouse_dsn) as conn:
        q = lambda sql: conn.execute(sql, (sorted(want),)).fetchall()  # noqa: E731
        marts = q("SELECT order_id, count(*), sum(paid), sum(refunded), bool_and(is_test) "
                  "FROM marts.mart_shopify_orders WHERE order_id = ANY(%s) GROUP BY 1 ORDER BY 1")  # fmt: skip
        dup = conn.execute("SELECT sum(duplicates) FROM monitoring.webhook_deliveries").fetchone()
        stock_row = conn.execute("SELECT available FROM marts.mart_shopify_inventory LIMIT 1").fetchone()
        elsewhere = q("SELECT count(*) FROM marts.fct_orders WHERE order_id = ANY(%s)")[0][0]
    by_order = {r[0]: r for r in marts}
    check("dbt has every order once", set(by_order) == want and all(r[1] == 1 for r in marts), f"{len(marts)} orders")
    r = by_order.get(f"shopify:{live}")
    check("payment and refund of the webhook order", r is not None and (float(r[2]), float(r[3])) == (300.0, 100.0), r)
    check("orders of the test gateway are marked as tests", all(r[4] for r in marts))
    check("repeats were counted, not stored twice", dup is not None and (dup[0] or 0) >= 20, dup)
    check("stock is the newest level", stock_row is not None and stock_row[0] == 4, stock_row)
    check("the retail marts contain no Shopify order", elsewhere == 0)


def raw_payloads(lake: Any) -> int:
    t = lake.read_table("bronze", "events", columns=["topic"])
    return sum(v == "shopify.raw" for v in t["topic"].to_pylist()) if t.num_rows else 0


if __name__ == "__main__":
    raise SystemExit(main())
