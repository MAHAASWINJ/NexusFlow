import { useState } from "react";
import { useApi } from "../lib/api";
import { delta, fmt } from "../lib/format";
import { BarSeriesChart, LineSeriesChart } from "../components/charts";
import { DayOrders } from "../components/drilldown";
import { Async, Card, DataTable, DateRangePicker, PageHeader, rangeQuery, Select, Stat, StatusBadge, Updated,
  type DateRange } from "../components/ui";

type Row = Record<string, number | string | null>;
const DAYS = [7, 14, 30, 90].map((d) => ({ value: d, label: `Last ${d} days` }));

interface Overview {
  today: Row | null; previous_day: Row | null; time_basis: string;
  totals: Row; customers: Row; fraud: Row; data_quality: Row;
}

export function Overview() {
  const ov = useApi<Overview>("/api/v1/analytics/overview", 30000);
  const rev = useApi<Row[]>("/api/v1/analytics/revenue?days=30", 60000);
  const live = useApi<{ records_per_second_1m: number; connected: boolean; totals: Record<string, number> }>("/api/v1/realtime", 5000);
  return (
    <>
      <PageHeader title="Overview" subtitle="Business health from the warehouse marts (event time, UTC days) and the live stream.">
        <Updated at={ov.updatedAt} loading={ov.loading} />
      </PageHeader>
      <Async state={ov} isEmpty={(d) => !d.today} emptyHint="Run the warehouse pipeline to build the marts.">
        {(d) => {
          const t = d.today!, p = d.previous_day ?? {};
          const dq = d.data_quality;
          const invalid = Number(dq.rejected) / (Number(dq.valid) + Number(dq.rejected) || 1);
          return (
            <div className="grid grid-cols-2 gap-3 lg:grid-cols-4">
              <Stat label={`Revenue · ${fmt.date(t.date_day)}`} value={fmt.usd(t.gross_revenue_usd)}
                trend={delta(t.gross_revenue_usd, p.gross_revenue_usd)} hint="vs previous day" />
              <Stat label="Orders paid" value={fmt.int(t.orders_paid)} trend={delta(t.orders_paid, p.orders_paid)} hint="vs previous day" />
              <Stat label="Session conversion" value={fmt.pct(t.session_conversion_rate)}
                trend={delta(t.session_conversion_rate, p.session_conversion_rate)} />
              <Stat label="Payment failure rate" value={fmt.pct(t.payment_failure_rate)}
                trend={delta(t.payment_failure_rate, p.payment_failure_rate)} invertTrend />
              <Stat label="Revenue to date" value={fmt.usd(d.totals.revenue_usd)} hint={`${d.totals.days} days of data`} />
              <Stat label="Customers" value={fmt.int(d.customers.customers)} hint={`${fmt.int(d.customers.buyers)} have bought`} />
              <Stat label="Confirmed fraud" value={fmt.int(d.fraud.fraud_orders)} hint={`${fmt.usd(d.fraud.fraud_amount_usd)} of ${fmt.int(d.fraud.labelled)} labelled orders`} />
              <Stat label="Live throughput" value={live.data ? `${fmt.num(live.data.records_per_second_1m, 1)}/s` : "—"}
                hint={live.data?.connected ? "records/s, last minute" : "stream disconnected"} />
              <div className="col-span-2 lg:col-span-4">
                <Card title="Data quality" subtitle="Rejected records over all arrivals">
                  <div className="flex items-center gap-3 text-sm">
                    <StatusBadge status={invalid > 0.05 ? "fail" : invalid > 0.025 ? "warn" : "ok"} label={fmt.pct(invalid, 2) + " invalid"} />
                    <span className="text-text-muted">{fmt.int(dq.valid)} valid · {fmt.int(dq.rejected)} quarantined</span>
                  </div>
                </Card>
              </div>
            </div>
          );
        }}
      </Async>
      <div className="mt-4">
        <Card title="Daily revenue" subtitle="Gross revenue from completed payments (USD), last 30 days">
          <Async state={rev} isEmpty={(d) => !d.length}>
            {(d) => <LineSeriesChart data={d} x="date_day" area label="Daily revenue" xFormat={fmt.date}
              yFormat={(v) => fmt.compact(v)} series={[{ key: "gross_revenue_usd", label: "Gross revenue", format: (v) => fmt.usd(v) }]} />}
          </Async>
        </Card>
      </div>
    </>
  );
}

export function Revenue() {
  const [range, setRange] = useState<DateRange>({ days: 30 });
  const [day, setDay] = useState<string>();
  const rev = useApi<Row[]>(`/api/v1/analytics/revenue?${rangeQuery(range)}`, 60000);
  const open = (row: Record<string, unknown>) => setDay(String(row.date_day).slice(0, 10));
  return (
    <>
      <PageHeader title="Revenue" subtitle="Daily KPIs from marts.mart_daily_kpis. Refunds are dated when they are issued. Click a day for its orders.">
        <DateRangePicker value={range} onChange={setRange} />
      </PageHeader>
      <Async state={rev} isEmpty={(d) => !d.length}>
        {(d) => (
          <div className="grid gap-4 lg:grid-cols-2">
            <Card title="Gross revenue (USD)" className="lg:col-span-2">
              <LineSeriesChart data={d} x="date_day" label="Gross revenue per day" xFormat={fmt.date} yFormat={fmt.compact}
                series={[{ key: "gross_revenue_usd", label: "Gross revenue", format: (v) => fmt.usd(v) }]} area />
            </Card>
            <Card title="Orders paid per day" subtitle="Click a bar for that day's orders">
              <BarSeriesChart data={d} x="date_day" label="Orders paid" xFormat={fmt.date} onBarClick={open}
                series={[{ key: "orders_paid", label: "Orders paid", format: fmt.int }]} />
            </Card>
            <Card title="Average order value (USD)">
              <LineSeriesChart data={d} x="date_day" label="Average order value" xFormat={fmt.date}
                series={[{ key: "avg_order_value_usd", label: "AOV", format: (v) => fmt.usd(v, true) }]} />
            </Card>
            {day && <DayOrders day={day} onClose={() => setDay(undefined)} />}
            <Card title="Daily detail" subtitle="Click a row for that day's orders" className="lg:col-span-2">
              <DataTable rows={[...d].reverse()} onRowClick={open} columns={[
                { key: "date_day", label: "Date", render: (r) => fmt.date(r.date_day) },
                { key: "sessions", label: "Sessions", align: "right", render: (r) => fmt.int(r.sessions) },
                { key: "orders_paid", label: "Orders", align: "right", render: (r) => fmt.int(r.orders_paid) },
                { key: "gross_revenue_usd", label: "Gross", align: "right", render: (r) => fmt.usd(r.gross_revenue_usd) },
                { key: "refunds_usd", label: "Refunds", align: "right", render: (r) => fmt.usd(r.refunds_usd) },
                { key: "net_revenue_usd", label: "Net", align: "right", render: (r) => fmt.usd(r.net_revenue_usd) },
                { key: "paying_customers", label: "Buyers", align: "right", render: (r) => fmt.int(r.paying_customers) },
              ]} />
            </Card>
          </div>
        )}
      </Async>
    </>
  );
}

interface FunnelData { stages: { stage: string; sessions: number; rate_from_start: number | null }[]; daily: Row[] }

export function Funnel() {
  const [days, setDays] = useState(30);
  const f = useApi<FunnelData>(`/api/v1/analytics/funnel?days=${days}`, 60000);
  const names: Record<string, string> = { sessions: "Sessions", viewed: "Viewed a product", added_to_cart: "Added to cart",
    started_checkout: "Started checkout", ordered: "Placed order", paid: "Paid" };
  return (
    <>
      <PageHeader title="Conversion funnel" subtitle="Sessions reaching each stage (a session counts once per stage).">
        <Select label="Range" value={days} onChange={setDays} options={DAYS} />
      </PageHeader>
      <Async state={f} isEmpty={(d) => !d.stages[0]?.sessions}>
        {(d) => (
          <div className="grid gap-4 lg:grid-cols-2">
            <Card title="Stages">
              <BarSeriesChart horizontal height={280} label="Funnel stages" data={d.stages.map((s) => ({ ...s, name: names[s.stage] }))}
                x="name" series={[{ key: "sessions", label: "Sessions", format: fmt.int }]} yFormat={fmt.compact} />
            </Card>
            <Card title="Stage conversion">
              <DataTable rows={d.stages.map((s, i) => ({ ...s, step: i ? s.sessions / (d.stages[i - 1].sessions || 1) : 1 }))} columns={[
                { key: "stage", label: "Stage", render: (r) => names[r.stage as string] },
                { key: "sessions", label: "Sessions", align: "right", render: (r) => fmt.int(r.sessions) },
                { key: "step", label: "From previous", align: "right", render: (r) => fmt.pct(r.step) },
                { key: "rate_from_start", label: "From start", align: "right", render: (r) => fmt.pct(r.rate_from_start) },
              ]} />
            </Card>
            <Card title="Overall conversion per day" className="lg:col-span-2">
              <LineSeriesChart data={d.daily} x="session_date" label="Daily conversion" xFormat={fmt.date} yFormat={(v) => fmt.pct(v, 0)}
                series={[{ key: "overall_conversion", label: "Sessions that paid", format: (v) => fmt.pct(v, 2) }]} />
            </Card>
          </div>
        )}
      </Async>
    </>
  );
}

export function Products() {
  const [days, setDays] = useState(7);
  const [sort, setSort] = useState("views");
  const p = useApi<Row[]>(`/api/v1/analytics/products?days=${days}&limit=20&sort=${sort}`, 60000);
  return (
    <>
      <PageHeader title="Products" subtitle="Purchases are attributed to units added in sessions that paid (orders carry no line items).">
        <Select label="Range" value={days} onChange={setDays} options={DAYS} />
        <Select label="Rank by" value={sort} onChange={setSort} options={[
          { value: "views", label: "Views" }, { value: "cart_additions", label: "Cart additions" },
          { value: "units_in_paid_sessions", label: "Units in paid sessions" }]} />
      </PageHeader>
      <Async state={p} isEmpty={(d) => !d.length}>
        {(d) => (
          <div className="grid gap-4 lg:grid-cols-2">
            <Card title={`Top 20 by ${sort.replace(/_/g, " ")}`}>
              <BarSeriesChart horizontal height={480} data={d} x="product_id" label="Top products"
                series={[{ key: sort, label: sort.replace(/_/g, " "), format: fmt.int }]} yFormat={fmt.compact} />
            </Card>
            <Card title="Detail">
              <DataTable rows={d} columns={[
                { key: "product_id", label: "Product" },
                { key: "views", label: "Views", align: "right", render: (r) => fmt.int(r.views) },
                { key: "cart_additions", label: "Cart adds", align: "right", render: (r) => fmt.int(r.cart_additions) },
                { key: "view_to_cart_rate", label: "View→cart", align: "right", render: (r) => fmt.pct(r.view_to_cart_rate) },
                { key: "units_in_paid_sessions", label: "Units sold", align: "right", render: (r) => fmt.int(r.units_in_paid_sessions) },
              ]} />
            </Card>
          </div>
        )}
      </Async>
    </>
  );
}

interface PaymentsData { by_method: Row[]; by_country: Row[]; failure_reasons: Row[] }

export function Payments() {
  const [days, setDays] = useState(30);
  const p = useApi<PaymentsData>(`/api/v1/analytics/payments?days=${days}`, 60000);
  return (
    <>
      <PageHeader title="Payments" subtitle="Payment attempts, failures and revenue by method and country.">
        <Select label="Range" value={days} onChange={setDays} options={DAYS} />
      </PageHeader>
      <Async state={p} isEmpty={(d) => !d.by_method.length}>
        {(d) => (
          <div className="grid gap-4 lg:grid-cols-2">
            <Card title="Revenue by payment method (USD)">
              <BarSeriesChart data={d.by_method} x="payment_method" label="Revenue by method" yFormat={fmt.compact}
                series={[{ key: "revenue_usd", label: "Revenue", format: (v) => fmt.usd(v) }]} />
            </Card>
            <Card title="Failure reasons" subtitle="Failed attempts (a later retry may still succeed)">
              <BarSeriesChart horizontal data={d.failure_reasons} x="failure_reason" label="Failure reasons" height={240}
                series={[{ key: "failures", label: "Failures", format: fmt.int, color: "#d03b3b" }]} />
            </Card>
            <Card title="By method">
              <DataTable rows={d.by_method} columns={[
                { key: "payment_method", label: "Method" },
                { key: "attempts", label: "Attempts", align: "right", render: (r) => fmt.int(r.attempts) },
                { key: "failed", label: "Failed", align: "right", render: (r) => fmt.int(r.failed) },
                { key: "failure_rate", label: "Failure rate", align: "right", render: (r) => fmt.pct(r.failure_rate) },
                { key: "revenue_usd", label: "Revenue", align: "right", render: (r) => fmt.usd(r.revenue_usd) },
              ]} />
            </Card>
            <Card title="By country">
              <DataTable rows={d.by_country} columns={[
                { key: "country", label: "Country" },
                { key: "attempts", label: "Attempts", align: "right", render: (r) => fmt.int(r.attempts) },
                { key: "failure_rate", label: "Failure rate", align: "right", render: (r) => fmt.pct(r.failure_rate) },
                { key: "revenue_usd", label: "Revenue", align: "right", render: (r) => fmt.usd(r.revenue_usd) },
              ]} />
            </Card>
          </div>
        )}
      </Async>
    </>
  );
}
