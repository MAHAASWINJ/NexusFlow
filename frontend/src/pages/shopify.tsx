import { useApi } from "../lib/api";
import { fmt } from "../lib/format";
import { BarSeriesChart } from "../components/charts";
import { ModeBadge, type Indicator } from "../components/source";
import { Async, Card, DataTable, Empty, ErrorState, Loading, PageHeader, Stat, StatusBadge } from "../components/ui";

type Row = Record<string, unknown>;

interface Status {
  configured: boolean; indicator: Indicator;
  connection: { connected: boolean; error: string | null; shop?: string; development_store?: boolean; subscribed?: string[]; not_subscribed?: string[] } | null;
  webhooks: Row | null; backfill: Row | null;
  deliveries: Record<"total" | "published" | "ignored" | "unpublished" | "duplicates" | "events" | "last_hour" | "median_delay_s", number | null> | null;
  reconciliation: { finished_at: string; orders_checked: number; events_missing: number } | null;
}
interface Woo {
  configured: boolean; indicator: Indicator; local: boolean;
  connection: { connected: boolean; error: string | null; shop?: string; missing_webhooks?: string[] } | null;
  webhooks: Row | null;
}
interface Analytics { daily: Row[]; totals: Row[]; orders: Row[]; products: Row[]; inventory: Row[] }

const money = (v: unknown, currency: unknown) =>
  typeof v === "number" ? new Intl.NumberFormat("en-US", { style: "currency", currency: String(currency ?? "USD") }).format(v) : "—";

export function Shopify() {
  const s = useApi<Status>("/api/v1/shopify/status", 10000);
  const w = useApi<Woo>("/api/v1/shopify/woocommerce", 10000);
  const woo = w.data && (w.data.configured || w.data.webhooks) ? w.data : null;
  return (
    <>
      <PageHeader title="Online shop" subtitle="Orders, payments, refunds, products and stock of the connected Shopify or WooCommerce shop, from its webhooks and API. Customers appear only as a hash.">
        {s.data && (s.data.configured || w.data) && <ModeBadge mode={woo && !s.data.configured ? woo.indicator : s.data.indicator} />}
      </PageHeader>
      {woo && <WooShop shop={woo} />}
      <Async state={s}>{(d) => {
        const shopify = Boolean(d.configured || d.webhooks || d.backfill);
        if (shopify || woo) return <Store status={d} shopify={shopify} />;
        // This answer asks the shop itself and can take seconds. Until then nobody knows whether one is connected.
        if (!w.data) return w.error ? <ErrorState message={w.error.message} onRetry={w.reload} /> : <Loading />;
        return (
          <Card><Empty title="No shop connected" hint="Connect Shopify (docs/shopify.md) or a free WooCommerce shop (docs/woocommerce.md). Nothing is shown in its place." /></Card>
        );
      }}</Async>
    </>
  );
}

function WooShop({ shop: w }: { shop: Woo }) {
  const last = w.webhooks?.last_success_at;
  return (
    <div className="mb-4 space-y-3">
      {w.connection?.error && <ErrorState message={`WooCommerce: ${w.connection.error} Last webhook: ${last ? fmt.datetime(last) : "never"}.`} />}
      {Boolean(w.connection?.missing_webhooks?.length) && (
        <div className="rounded-lg border border-warn/40 bg-warn-soft px-4 py-2 text-sm text-warn" role="status">
          No active WooCommerce webhook for: {w.connection!.missing_webhooks!.join(", ")}. These changes arrive only with the hourly sync.
        </div>
      )}
      <div className="grid grid-cols-2 gap-3 lg:grid-cols-4">
        <Stat label="WooCommerce" value={<ModeBadge mode={w.indicator} />} hint={w.connection?.shop ?? undefined} />
        <Stat label="Last webhook" value={<span className="text-lg">{last ? fmt.datetime(last) : "none yet"}</span>} hint={`${fmt.int(w.webhooks?.received ?? 0)} received`} />
        {w.local && <Stat label="Kind of shop" value={<span className="text-lg">On this machine</span>} hint="its orders are test orders, never revenue" />}
      </div>
    </div>
  );
}

function Store({ status: d, shopify }: { status: Status; shopify: boolean }) {
  const a = useApi<Analytics>("/api/v1/shopify/analytics", 30000);
  const deliveries = useApi<Row[]>("/api/v1/shopify/deliveries?limit=30", 10000);
  const real = a.data?.totals.filter((t) => !t.is_test) ?? [];
  const test = a.data?.totals.filter((t) => t.is_test) ?? [];
  const lastSuccess = d.webhooks?.last_success_at ?? d.backfill?.last_success_at;
  const problem = d.connection?.error ?? (d.webhooks?.status === "disconnected" ? String(d.webhooks.last_error) : null);
  return (
    <div className="space-y-4">
      {problem && <ErrorState message={`${problem} Last successful ingestion: ${lastSuccess ? fmt.datetime(lastSuccess) : "never"}.`} />}
      {Boolean(d.connection?.not_subscribed?.length) && (
        <div className="rounded-lg border border-warn/40 bg-warn-soft px-4 py-2 text-sm text-warn" role="status">
          No webhook for: {d.connection!.not_subscribed!.join(", ")}. These changes arrive only by backfill or reconciliation.
        </div>
      )}
      {shopify && <div className="grid grid-cols-2 gap-3 lg:grid-cols-4">
        <Stat label="Store" value={<span className="text-lg">{d.connection?.shop ?? "—"}</span>} hint={d.connection?.development_store ? "development store" : undefined} />
        <Stat label="Last webhook" value={<span className="text-lg">{d.webhooks?.last_success_at ? fmt.datetime(d.webhooks.last_success_at) : "none yet"}</span>} hint={`${fmt.int(d.deliveries?.last_hour ?? 0)} in the last hour`} />
        <Stat label="Deliveries, 24 h" value={fmt.int(d.deliveries?.total ?? 0)} hint={`${fmt.int(d.deliveries?.duplicates ?? 0)} repeats, ${fmt.int(d.deliveries?.unpublished ?? 0)} not published`} />
        <Stat label="Reconciliation" value={<span className="text-lg">{d.reconciliation ? `${fmt.int(d.reconciliation.events_missing)} events recovered` : "not run yet"}</span>}
          hint={d.reconciliation ? `${fmt.int(d.reconciliation.orders_checked)} orders, ${fmt.datetime(d.reconciliation.finished_at)}` : undefined} />
      </div>}
      <Async state={a} isEmpty={(x) => !x.orders.length && !x.products.length && !x.inventory.length}
        emptyHint="Records appear after the first webhook or backfill and the next warehouse run.">
        {(x) => (
          <div className="space-y-4">
            <div className="grid grid-cols-2 gap-3 lg:grid-cols-4">
              {real.length ? real.map((t) => (
                <Stat key={`${String(t.source)}-${String(t.currency)}`} label={`Net revenue, ${String(t.currency)}`} value={money(t.net_revenue, t.currency)}
                  hint={`${fmt.int(t.orders)} orders, ${money(t.refunds, t.currency)} refunded`} />
              )) : <Stat label="Real revenue" value="None" hint="only test orders so far" />}
              {test.map((t) => (
                <Stat key={`test-${String(t.source)}-${String(t.currency)}`} label={`Test revenue, ${String(t.source) === "shopify" ? "Shopify" : "WooCommerce"}`} value={money(t.net_revenue, t.currency)}
                  hint={`${fmt.int(t.orders)} test orders, ${money(t.refunds, t.currency)} refunded. Not real money`} />
              ))}
            </div>
            <Card title="Orders and refunds per day" subtitle="Including test orders (UTC)">
              <BarSeriesChart data={x.daily} x="date_day" label="Orders and refunds per day" xFormat={fmt.date}
                series={[{ key: "orders", label: "Orders", format: fmt.int }, { key: "refund_count", label: "Refunds", format: fmt.int }]} />
            </Card>
            <Card title="Latest orders">
              <DataTable rows={x.orders} max={20} empty="No orders yet" columns={[
                { key: "order_name", label: "Order" }, { key: "source", label: "Shop" }, { key: "created_at", label: "Created", render: (r) => fmt.datetime(r.created_at) },
                { key: "financial_status", label: "Payment", render: (r) => String(r.financial_status ?? "—") },
                { key: "fulfillment_status", label: "Fulfilment", render: (r) => String(r.fulfillment_status ?? "—") },
                { key: "current_total", label: "Total", align: "right", render: (r) => money(r.current_total, r.currency) },
                { key: "refunded", label: "Refunded", align: "right", render: (r) => money(r.refunded, r.currency) },
                { key: "is_test", label: "", render: (r) => r.is_test ? <StatusBadge status="info" label="test order" /> : null },
              ]} />
            </Card>
            <div className="grid gap-4 lg:grid-cols-2">
              <Card title="Lowest stock" subtitle="Units available per location, as last reported">
                <DataTable rows={x.inventory} max={15} empty="No stock levels yet" columns={[
                  { key: "product_title", label: "Product", render: (r) => String(r.product_title ?? `item ${String(r.inventory_item_id)}`) },
                  { key: "variant_title", label: "Variant", render: (r) => String(r.variant_title ?? "—") },
                  { key: "available", label: "Available", align: "right", render: (r) => r.available === null ? "not tracked" : fmt.int(r.available) },
                ]} />
              </Card>
              <Card title="Products by units sold">
                <DataTable rows={x.products} max={15} empty="No products yet" columns={[
                  { key: "title", label: "Product" }, { key: "status", label: "Status" },
                  { key: "units_sold", label: "Units", align: "right", render: (r) => fmt.int(r.units_sold) },
                ]} />
              </Card>
            </div>
          </div>
        )}
      </Async>
      <Card title="Webhook deliveries" subtitle="Shopify repeats a failed delivery. WooCommerce does not: the hourly sync fetches what is missing.">
        <Async state={deliveries}>
          {(rows) => <DataTable rows={rows} max={20} empty="No webhook received yet" columns={[
            { key: "received_at", label: "Received", render: (r) => fmt.datetime(r.received_at) }, { key: "provider", label: "Shop" }, { key: "topic", label: "Topic" },
            { key: "status", label: "Status", render: (r) => <StatusBadge status={r.status === "published" ? "ok" : r.status === "ignored" ? "info" : "fail"} label={String(r.status)} /> },
            { key: "events", label: "Events", align: "right" }, { key: "duplicates", label: "Repeats", align: "right" },
            { key: "error", label: "Error", render: (r) => String(r.error ?? "—") },
          ]} />}
        </Async>
      </Card>
    </div>
  );
}
