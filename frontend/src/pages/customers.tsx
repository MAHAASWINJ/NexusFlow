import { useState } from "react";
import { Link, useNavigate, useParams } from "react-router-dom";
import { Search } from "lucide-react";
import { useApi } from "../lib/api";
import { fmt } from "../lib/format";
import { BarSeriesChart } from "../components/charts";
import { Async, Card, DataTable, PageHeader, Stat, StatusBadge } from "../components/ui";

type Row = Record<string, number | string | boolean | null>;

export function Customers() {
  const [search, setSearch] = useState("");
  const [query, setQuery] = useState("");
  const nav = useNavigate();
  const c = useApi<Row[]>(`/api/v1/analytics/customers?limit=50${query ? `&search=${encodeURIComponent(query)}` : ""}`);
  return (
    <>
      <PageHeader title="Customers" subtitle="Top customers by lifetime spend. Home country and usual device are the most frequent values seen.">
        <form onSubmit={(e) => { e.preventDefault(); setQuery(search.trim()); }} className="flex items-center gap-2">
          <label className="sr-only" htmlFor="cust-search">Customer id</label>
          <input id="cust-search" value={search} onChange={(e) => setSearch(e.target.value)} placeholder="Search C000042"
            className="w-44 rounded-md border border-ink-line bg-ink-2 px-2 py-1 text-sm" />
          <button className="inline-flex items-center gap-1 rounded-md bg-brand-strong px-3 py-1 text-sm font-medium text-black hover:bg-brand">
            <Search size={14} aria-hidden /> Search
          </button>
        </form>
      </PageHeader>
      <Card>
        <Async state={c} isEmpty={(d) => !d.length} emptyHint="No customer matches that id.">
          {(d) => (
            <DataTable rows={d} onRowClick={(r) => nav(`/customers/${r.customer_id}`)} columns={[
              { key: "customer_id", label: "Customer", render: (r) => <span className="text-brand">{String(r.customer_id)}</span> },
              { key: "home_country", label: "Country" },
              { key: "usual_device", label: "Device" },
              { key: "sessions", label: "Sessions", align: "right", render: (r) => fmt.int(r.sessions) },
              { key: "paid_orders", label: "Orders", align: "right", render: (r) => fmt.int(r.paid_orders) },
              { key: "lifetime_spend_usd", label: "Lifetime spend", align: "right", render: (r) => fmt.usd(r.lifetime_spend_usd) },
              { key: "last_purchase_ts", label: "Last purchase", render: (r) => fmt.datetime(r.last_purchase_ts) },
            ]} />
          )}
        </Async>
      </Card>
    </>
  );
}

interface CustomerData { profile: Row; daily_activity: Row[]; orders: Row[]; latest_features: Row | null }
interface PurchaseScore { probability_purchase_7d: number; segment: string; model_version: string; features_found: boolean; latency_ms: number }

export function CustomerDetail() {
  const { id = "" } = useParams();
  const c = useApi<CustomerData>(`/api/v1/analytics/customers/${encodeURIComponent(id)}`);
  const score = useApi<PurchaseScore>(`/api/v1/predict/purchase/${encodeURIComponent(id)}`);
  return (
    <>
      <PageHeader title={`Customer ${id}`} subtitle="Profile from marts.dim_customers, daily activity, orders and a live purchase-propensity score.">
        <Link to="/customers" className="text-sm text-text-muted hover:text-text">← All customers</Link>
      </PageHeader>
      <Async state={c}>
        {(d) => (
          <div className="grid gap-4 lg:grid-cols-4">
            <Stat label="Lifetime spend" value={fmt.usd(d.profile.lifetime_spend_usd)} hint={`${fmt.int(d.profile.paid_orders)} paid orders`} />
            <Stat label="Sessions" value={fmt.int(d.profile.sessions)} hint={`first seen ${fmt.date(d.profile.first_seen_ts)}`} />
            <Stat label="Home country / device" value={`${d.profile.home_country ?? "—"} · ${d.profile.usual_device ?? "—"}`} />
            <Card title="Purchase in next 7 days">
              {score.error ? <div className="text-xs text-text-muted">{score.error.message}</div> : score.data ? (
                <div>
                  <div className="num text-2xl font-semibold">{fmt.pct(score.data.probability_purchase_7d)}</div>
                  <div className="mt-1 flex items-center gap-2 text-xs text-text-faint">
                    <StatusBadge status={score.data.segment === "high" ? "ok" : score.data.segment === "medium" ? "warn" : "info"}
                      label={`${score.data.segment} propensity`} />
                    model v{score.data.model_version}{!score.data.features_found && " · no online features"}
                  </div>
                </div>
              ) : <div className="text-xs text-text-muted">scoring…</div>}
            </Card>
            <Card title="Daily activity" className="lg:col-span-4">
              <BarSeriesChart data={d.daily_activity} x="activity_date" xFormat={fmt.date} label="Daily activity" stacked
                series={[{ key: "views", label: "Views", format: fmt.int }, { key: "cart_additions", label: "Cart additions", format: fmt.int },
                  { key: "purchases", label: "Purchases", format: fmt.int }]} />
            </Card>
            <Card title="Orders" className="lg:col-span-4">
              <DataTable rows={d.orders} empty="No orders yet" columns={[
                { key: "order_id", label: "Order" },
                { key: "created_ts", label: "Created", render: (r) => fmt.datetime(r.created_ts) },
                { key: "paid_amount_usd", label: "Amount", align: "right", render: (r) => fmt.usd(r.paid_amount_usd, true) },
                { key: "status", label: "Status", render: (r) => <StatusBadge status={r.status === "paid" ? "ok" : r.status === "refunded" || r.status === "payment_failed" ? "warn" : "info"} label={String(r.status)} /> },
                { key: "payment_method", label: "Method" },
                { key: "country", label: "Country" },
                { key: "is_fraud", label: "Fraud label", render: (r) => r.is_fraud === null ? <span className="text-text-faint">pending</span>
                  : <StatusBadge status={r.is_fraud ? "fraud" : "ok"} label={r.is_fraud ? "fraud" : "legitimate"} /> },
              ]} />
            </Card>
          </div>
        )}
      </Async>
    </>
  );
}

export function Propensity() {
  const p = useApi<Row[]>("/api/v1/predict/purchase?limit=50", 120000);
  return (
    <>
      <PageHeader title="Purchase propensity" subtitle="Champion model scores for every customer in the newest feature snapshot: probability of a purchase in the next 7 days. Use it to target campaigns." />
      <Card title="Highest-propensity customers">
        <Async state={p} isEmpty={(d) => !d.length} emptyHint="Train the purchase model and build features first.">
          {(d) => (
            <DataTable rows={d} columns={[
              { key: "customer_id", label: "Customer", render: (r) => <Link className="text-brand" to={`/customers/${r.customer_id}`}>{String(r.customer_id)}</Link> },
              { key: "probability_purchase_7d", label: "P(purchase, 7 d)", align: "right", render: (r) => fmt.pct(r.probability_purchase_7d) },
              { key: "views_7d", label: "Views 7 d", align: "right", render: (r) => fmt.int(r.views_7d) },
              { key: "cart_additions_7d", label: "Cart adds 7 d", align: "right", render: (r) => fmt.int(r.cart_additions_7d) },
              { key: "purchases_30d", label: "Purchases 30 d", align: "right", render: (r) => fmt.int(r.purchases_30d) },
              { key: "days_since_last_purchase", label: "Days since purchase", align: "right",
                render: (r) => Number(r.days_since_last_purchase) >= 999 ? "never" : fmt.int(r.days_since_last_purchase) },
              { key: "snapshot_date", label: "Snapshot", render: (r) => fmt.date(r.snapshot_date) },
            ]} />
          )}
        </Async>
      </Card>
    </>
  );
}
