# Connect a WooCommerce shop

WooCommerce is a free, open-source shop (GPL). It needs no account and no payment, so it is the free alternative
to a Shopify store. Its orders use the same tables, features and dashboard page (*Online shop*) as Shopify's.

**Verification status:** verified on 28 December 2026 with a real WooCommerce 11.4.1 on the development machine
(`scripts/verify_woocommerce.py`, 16 checks): orders from its checkout, payment, partial refund, cancellation, stock, and
an order whose webhook was lost, from the shop to the dashboard's API. **Not verified:** a shop on a web host, https and a
card payment.

## A shop on this machine

No Docker and no MySQL: PHP's own web server and an SQLite file. About 300 MB on disk.

```powershell
.venv\Scripts\python -m nexusflow.stack fetch --shop       # PHP, WordPress, WooCommerce; checksums pinned
.venv\Scripts\python -m nexusflow.shop init                # install, sample catalogue, API key, webhooks
.venv\Scripts\python -m nexusflow.stack down api flows     # they read .env when they start
.venv\Scripts\python -m nexusflow.stack up all webhooks shop
.venv\Scripts\python -m nexusflow.connectors.woocommerce check
```

The webhook appears on the dashboard within seconds. The order list and the charts follow with the hourly warehouse run, or
at once with `python -m orchestration.flows warehouse_pipeline`.

Open <http://127.0.0.1:18090>, put something in the cart and choose *Cash on delivery*. The admin login is in
`data/woocommerce/admin.txt`. On Linux and macOS install PHP 8.x with the sqlite3, mbstring, xml and curl modules
instead.

- The records are real records of real shop software, but nobody can pay in it. They are marked **test orders** and
  never counted as revenue.
- The products are the simple ones of WooCommerce's own sample catalogue, with 100 units each in stock.
- Do not expose this shop to the internet: PHP's built-in server is not made for that.

## A shop with real customers

Any WooCommerce shop on a web host works. In its admin area:

1. *WooCommerce → Settings → Advanced → REST API*: add a key with **Read** permission.
2. *Webhooks*: add one for each of order created, order updated, product created, product updated and product deleted. API
   version *WP REST API Integration v3*, one common secret, delivery URL
   `https://<your tunnel>/api/v1/ingest/woocommerce` (a tunnel to port 18010, as in [shopify.md](shopify.md)).
3. In `.env`:

```ini
WOOCOMMERCE_URL=https://shop.example.com
WOOCOMMERCE_CONSUMER_KEY=ck_...
WOOCOMMERCE_CONSUMER_SECRET=cs_...
WOOCOMMERCE_WEBHOOK_SECRET=...
```

4. Load the history: `python -m nexusflow.connectors.woocommerce sync --days 60`.

## What happens to an order

1. The HMAC-SHA256 signature is checked over the raw body. Without the secret nothing is accepted.
2. Only the mapped events are kept. Name, address, e-mail, phone, IP address and notes are never stored; the customer
   becomes a keyed hash.
3. The shop gets its 200 after Kafka acknowledged the events. The existing Spark job takes them to Silver and Gold.

**WooCommerce does not repeat a failed webhook**, and switches one off after repeated failures. The sync closes the gap:
the hourly pipeline compares the last two days with the warehouse and publishes what is missing. The same order always has
the same event ids, so it counts once. Intermediate states that nobody delivered cannot be read back.

## Antivirus

Avast's behaviour shield can take PHP for malware (`IDP.Generic`), stop it, and move its `php.ini` to quarantine. The PHP
archive is checked against php.net's published SHA-256 before it is unpacked. Whether to add an exception for `tools\shop`
is your decision. If you do, delete `tools\shop` and `data\woocommerce`, then run `fetch --shop` and `shop init` again.
