import { useState, type FormEvent } from "react";
import { ShieldAlert, ShieldCheck } from "lucide-react";
import { api, ApiError, useApi } from "../lib/api";
import { can, useAuth } from "../lib/auth";
import { useLive } from "../lib/live";
import { fmt } from "../lib/format";
import { BarSeriesChart, LineSeriesChart } from "../components/charts";
import { DayOrders } from "../components/drilldown";
import { Async, Card, DataTable, Disconnected, ErrorState, FRAUD_RED, PageHeader, StatusBadge } from "../components/ui";

type Row = Record<string, number | string | boolean | null>;
interface FraudData { daily: Row[]; by_country: Row[]; recent_confirmed_fraud: Row[] }

export function FraudMonitor() {
  const f = useApi<FraudData>("/api/v1/analytics/fraud?days=30", 60000);
  const [day, setDay] = useState<string>();
  const recent = useApi<Row[]>("/api/v1/predictions/recent?model=fraud-detector&limit=30", 10000);
  const { snapshot, status } = useLive();
  return (
    <>
      <PageHeader title="Fraud monitoring" subtitle="Every completed payment on the live stream is scored by the fraud champion. Ground-truth labels arrive 30 minutes to 6 hours later." />
      {status === "closed" && <Disconnected />}
      <div className="grid gap-4 lg:grid-cols-2">
        <Card title="Flagged on the live stream" subtitle="Score at or above the model's decision threshold">
          {!snapshot ? <div className="py-6 text-sm text-text-muted">connecting…</div> : snapshot.recent_fraud_flags.length ? (
            <ul className="divide-y divide-ink-line">
              {snapshot.recent_fraud_flags.map((a) => (
                <li key={a.order_id} className="py-2 text-sm">
                  <div className="flex items-center gap-2">
                    <ShieldAlert size={16} className="text-danger" aria-hidden />
                    <span className="font-medium">{a.order_id}</span>
                    <span className="text-text-muted">{a.customer_id}</span>
                    <span className="num ml-auto">{fmt.usd(a.amount_usd, true)}</span>
                    <StatusBadge status="review" label={`score ${fmt.num(a.score, 2)}`} />
                  </div>
                  <div className="ml-6 text-xs text-text-faint">{a.reasons.join(" · ") || "model score only"}</div>
                </li>
              ))}
            </ul>
          ) : <div className="py-6 text-sm text-text-muted">No payments flagged since {fmt.datetime(snapshot.since)}. {fmt.int(snapshot.totals.payments_scored)} scored.</div>}
        </Card>
        <Card title="Recently scored payments" subtitle="With the label once it has arrived">
          <Async state={recent} isEmpty={(d) => !d.length} emptyHint="Predictions appear as payments stream in (needs a trained fraud model).">
            {(d) => <DataTable rows={d} max={12} columns={[
              { key: "entity_id", label: "Order" },
              { key: "score", label: "Score", align: "right", render: (r) => fmt.num(r.score, 3) },
              { key: "decision", label: "Decision", render: (r) => <StatusBadge status={r.decision ? "review" : "ok"} label={r.decision ? "review" : "approve"} /> },
              { key: "label", label: "Label", render: (r) => r.label === null ? <span className="text-text-faint">pending</span>
                : <StatusBadge status={r.label ? "fraud" : "ok"} label={r.label ? "fraud" : "legit"} /> },
              { key: "latency_ms", label: "Latency", align: "right", render: (r) => `${fmt.num(r.latency_ms, 0)} ms` },
            ]} />}
          </Async>
        </Card>
        <Async state={f} isEmpty={(d) => !d.daily.length}>
          {(d) => (
            <>
              <Card title="Confirmed fraud rate per day" subtitle="Fraud labels ÷ labelled paid orders, by order date. Click a day for its fraud orders">
                <LineSeriesChart data={d.daily} x="order_date" xFormat={fmt.date} label="Fraud rate" yFormat={(v) => fmt.pct(v, 1)}
                  onPointClick={(row) => setDay(String(row.order_date).slice(0, 10))}
                  series={[{ key: "fraud_rate", label: "Fraud rate", color: FRAUD_RED, format: (v) => fmt.pct(v, 2) }]} />
              </Card>
              <Card title="Confirmed fraud by country">
                <BarSeriesChart data={d.by_country} x="country" label="Fraud by country"
                  series={[{ key: "fraud", label: "Fraud orders", color: FRAUD_RED, format: fmt.int }]} />
              </Card>
              {day && <DayOrders day={day} fraudOnly onClose={() => setDay(undefined)} />}
              <Card title="Latest confirmed fraud" className="lg:col-span-2">
                <DataTable rows={d.recent_confirmed_fraud} empty="No confirmed fraud yet" columns={[
                  { key: "order_id", label: "Order" }, { key: "customer_id", label: "Customer" },
                  { key: "paid_ts", label: "Paid", render: (r) => fmt.datetime(r.paid_ts) },
                  { key: "paid_amount_usd", label: "Amount", align: "right", render: (r) => fmt.usd(r.paid_amount_usd, true) },
                  { key: "country", label: "Country" }, { key: "device_type", label: "Device" }, { key: "payment_method", label: "Method" },
                  { key: "failed_attempts", label: "Failed attempts", align: "right" },
                ]} />
              </Card>
            </>
          )}
        </Async>
      </div>
    </>
  );
}

interface ScoreResult {
  score: number; threshold: number; decision: "review" | "approve"; reasons: string[]; model_version: string;
  profile_found: boolean; latency_ms: number;
}

const FIELDS: { key: string; label: string; type: "text" | "number" | "select"; options?: string[] }[] = [
  { key: "customer_id", label: "Customer id", type: "text" },
  { key: "amount_usd", label: "Amount (USD)", type: "number" },
  { key: "payment_method", label: "Payment method", type: "select", options: ["card", "paypal", "upi", "bank_transfer"] },
  { key: "device_type", label: "Device", type: "select", options: ["desktop", "mobile", "tablet"] },
  { key: "country", label: "Country", type: "select", options: ["US", "GB", "DE", "FR", "IN", "CA"] },
  { key: "event_hour", label: "Hour (UTC)", type: "number" },
  { key: "failed_attempts_this_order", label: "Failed attempts on this order", type: "number" },
  { key: "session_views", label: "Product views in session", type: "number" },
  { key: "session_cart_additions", label: "Cart additions in session", type: "number" },
  { key: "session_seconds_to_payment", label: "Seconds from session start to payment", type: "number" },
];

export function FraudScoring() {
  const [form, setForm] = useState<Record<string, string>>({
    customer_id: "C000042", amount_usd: "180", payment_method: "card", device_type: "desktop", country: "US", event_hour: "14",
    failed_attempts_this_order: "0", session_views: "6", session_cart_additions: "2", session_seconds_to_payment: "420",
  });
  const [result, setResult] = useState<ScoreResult>();
  const [error, setError] = useState<string>();
  const [busy, setBusy] = useState(false);
  const canPredict = can(useAuth().session, "predict");

  const submit = async (e: FormEvent) => {
    e.preventDefault();
    setBusy(true);
    setError(undefined);
    try {
      const body: Record<string, string | number> = {};
      for (const f of FIELDS) body[f.key] = f.type === "number" ? Number(form[f.key]) : form[f.key];
      setResult(await api.post<ScoreResult>("/api/v1/predict/fraud", body));
    } catch (err) {
      setError((err as ApiError).message);
    } finally {
      setBusy(false);
    }
  };

  return (
    <>
      <PageHeader title="Fraud scoring" subtitle="Score a payment with the champion fraud model. The customer's history comes from the Feast online store; the transaction facts come from this form." />
      <div className="grid gap-4 lg:grid-cols-2">
        <Card title="Transaction">
          <form onSubmit={submit} className="grid grid-cols-1 gap-3 sm:grid-cols-2">
            {FIELDS.map((f) => (
              <label key={f.key} className="flex flex-col gap-1 text-xs text-text-muted">
                {f.label}
                {f.type === "select" ? (
                  <select value={form[f.key]} onChange={(e) => setForm({ ...form, [f.key]: e.target.value })}
                    className="rounded-md border border-ink-line bg-ink-2 px-2 py-1.5 text-sm text-text">
                    {f.options!.map((o) => <option key={o}>{o}</option>)}
                  </select>
                ) : (
                  <input type={f.type} value={form[f.key]} min={f.type === "number" ? 0 : undefined} step="any" required
                    onChange={(e) => setForm({ ...form, [f.key]: e.target.value })}
                    className="rounded-md border border-ink-line bg-ink-2 px-2 py-1.5 text-sm text-text" />
                )}
              </label>
            ))}
            <button disabled={busy || !canPredict} title={canPredict ? undefined : "Your role cannot run predictions"}
              className="rounded-md bg-brand-strong px-4 py-2 text-sm font-medium text-black hover:bg-brand disabled:opacity-60 sm:col-span-2">
              {busy ? "Scoring…" : canPredict ? "Score payment" : "Viewers cannot run predictions"}
            </button>
          </form>
        </Card>
        <Card title="Result">
          {error && <ErrorState message={error} />}
          {!error && !result && <div className="py-6 text-sm text-text-muted">Submit a transaction to see its fraud score.</div>}
          {result && (
            <div className="space-y-4">
              <div className="flex items-center gap-3">
                {result.decision === "review" ? <ShieldAlert size={36} className="text-danger" aria-hidden /> : <ShieldCheck size={36} className="text-brand" aria-hidden />}
                <div>
                  <div className="num text-3xl font-semibold">{fmt.pct(result.score)}</div>
                  <div className="text-xs text-text-faint">fraud probability · threshold {fmt.pct(result.threshold)}</div>
                </div>
                <div className="ml-auto"><StatusBadge status={result.decision} label={result.decision === "review" ? "Send to review" : "Approve"} /></div>
              </div>
              <div>
                <div className="mb-1 text-xs uppercase tracking-wide text-text-faint">Signals</div>
                {result.reasons.length ? <ul className="list-inside list-disc text-sm text-text-muted">{result.reasons.map((r) => <li key={r}>{r}</li>)}</ul>
                  : <div className="text-sm text-text-muted">No unusual signals versus the customer's history.</div>}
              </div>
              <div className="text-xs text-text-faint">
                model v{result.model_version} · {result.profile_found ? "customer profile found in the online store" : "no online profile (treated as a new customer)"} · {fmt.num(result.latency_ms, 0)} ms
              </div>
            </div>
          )}
        </Card>
      </div>
    </>
  );
}
