import { useState } from "react";
import { Check, Play } from "lucide-react";
import { api, ApiError, useApi } from "../lib/api";
import { can, useAuth } from "../lib/auth";
import { useLive } from "../lib/live";
import { fmt } from "../lib/format";
import { BarSeriesChart, LineSeriesChart } from "../components/charts";
import { Async, Card, DataTable, Disconnected, ErrorState, Loading, PageHeader, Stat, StatusBadge, Updated } from "../components/ui";

type Row = Record<string, unknown>;

export function LiveStream() {
  const { snapshot, status, lastMessage } = useLive();
  const windows = useApi<{ windows: Row[]; time_basis: string }>("/api/v1/analytics/realtime-windows?limit=60", 30000);
  return (
    <>
      <PageHeader title="Live stream" subtitle="Records as they arrive in Kafka (processing time, pushed over a WebSocket every 2 s), next to Spark's event-time windows.">
        <StatusBadge status={status === "open" && snapshot?.connected ? "ok" : status === "connecting" ? "warn" : "fail"}
          label={status === "open" ? (snapshot?.connected ? "live" : "API connected, Kafka down") : status} />
        <span className="text-xs text-text-faint">last update {fmt.ago(lastMessage)}</span>
      </PageHeader>
      {status === "closed" && <Disconnected />}
      {!snapshot ? <Loading label="Connecting to the live feed…" /> : (
        <div className="grid gap-4 lg:grid-cols-4">
          <Stat label="Throughput" value={`${fmt.num(snapshot.records_per_second_1m, 1)}/s`} hint="records/s, last minute" />
          <Stat label="Events seen" value={fmt.int(snapshot.totals.events)} hint={`since ${fmt.time(snapshot.since)} UTC`} />
          <Stat label="Rejected on arrival" value={fmt.int(snapshot.totals.invalid ?? 0)} hint="fail validation" />
          <Stat label="Payments scored" value={fmt.int(snapshot.totals.payments_scored ?? 0)} hint={`${fmt.int(snapshot.totals.payments_flagged ?? 0)} flagged`} />
          <Card title="Records per second" subtitle="Processing time (arrival at the API), last 5 minutes" className="lg:col-span-2">
            <LineSeriesChart data={snapshot.throughput} x="t" label="Records per second" area
              xFormat={(v) => fmt.time(new Date(Number(v) * 1000).toISOString())}
              series={[{ key: "records", label: "Records", format: fmt.int }]} />
          </Card>
          <Card title="Revenue per minute (USD)" subtitle="Processing time, completed payments" className="lg:col-span-2">
            <BarSeriesChart data={snapshot.minutes} x="minute" label="Revenue per minute" xFormat={fmt.time}
              series={[{ key: "revenue_usd", label: "Revenue", format: (v) => fmt.usd(v) }]} />
          </Card>
          <Card title="Event-time windows (Spark Gold)" subtitle={windows.data?.time_basis} className="lg:col-span-4">
            <Async state={windows} isEmpty={(d) => !d.windows.length} emptyHint="Windows appear once the 10-minute watermark passes them.">
              {(d) => <LineSeriesChart data={d.windows} x="window_start" label="Events per minute by event time" xFormat={fmt.time}
                series={[{ key: "events", label: "Events", format: fmt.int }, { key: "payments_completed", label: "Payments", format: fmt.int }]} />}
            </Async>
          </Card>
          <Card title="Latest events" className="lg:col-span-4">
            <DataTable rows={snapshot.recent_events as unknown as Row[]} max={25} empty="Waiting for events…" columns={[
              { key: "event_timestamp", label: "Event time", render: (r) => fmt.datetime(r.event_timestamp) },
              { key: "event_type", label: "Type" }, { key: "customer_id", label: "Customer" },
              { key: "product_id", label: "Product", render: (r) => String(r.product_id ?? "—") },
              { key: "amount_usd", label: "Amount", align: "right", render: (r) => fmt.usd(r.amount_usd, true) },
              { key: "country", label: "Country" }, { key: "device_type", label: "Device" },
            ]} />
          </Card>
        </div>
      )}
    </>
  );
}

export function Pipeline() {
  const services = useApi<Row[]>("/api/v1/system/services", 10000);
  const streaming = useApi<{ queries: Row[]; series: Row[]; time_basis: string }>("/api/v1/monitoring/streaming?minutes=60", 15000);
  const kafka = useApi<{ topics: Row[] }>("/api/v1/monitoring/kafka", 15000);
  const flows = useApi<Row[]>("/api/v1/monitoring/flows?limit=15", 20000);
  const series = (() => {
    const byMinute = new Map<string, Row>();
    for (const r of streaming.data?.series ?? []) {
      const k = String(r.minute);
      byMinute.set(k, { ...(byMinute.get(k) ?? { minute: k }), [String(r.query_name)]: r.rows });
    }
    return [...byMinute.values()];
  })();
  return (
    <>
      <PageHeader title="Pipeline health" subtitle="Services, Spark streaming queries, Kafka topics and Prefect flow runs.">
        <Updated at={streaming.updatedAt} loading={streaming.loading} />
      </PageHeader>
      <div className="grid gap-4 lg:grid-cols-2">
        <Card title="Services">
          <Async state={services}>
            {(d) => <DataTable rows={d} columns={[
              { key: "service", label: "Service" },
              { key: "running", label: "State", render: (r) => <StatusBadge status={r.running ? "running" : "stopped"} label={r.running ? "running" : "stopped"} /> },
              { key: "port", label: "Port", render: (r) => (r.port ? `127.0.0.1:${r.port}` : "—") },
              { key: "memory_mb", label: "Memory", align: "right", render: (r) => (r.memory_mb ? `${fmt.int(r.memory_mb)} MB` : "—") },
            ]} />}
          </Async>
        </Card>
        <Card title="Kafka topics">
          <Async state={kafka}>
            {(d) => <DataTable rows={d.topics} columns={[
              { key: "topic", label: "Topic" }, { key: "partitions", label: "Partitions", align: "right" },
              { key: "messages", label: "Messages retained", align: "right", render: (r) => fmt.int(r.messages) },
            ]} />}
          </Async>
        </Card>
        <Card title="Streaming queries" subtitle={streaming.data?.time_basis} className="lg:col-span-2">
          <Async state={streaming} isEmpty={(d) => !d.queries.length} emptyHint="Start the streaming job: python -m nexusflow.stack up streaming">
            {(d) => <DataTable rows={d.queries} columns={[
              { key: "query_name", label: "Query" },
              { key: "status", label: "Status", render: (r) => <StatusBadge status={String(r.status ?? "unknown")} /> },
              { key: "batch_id", label: "Batch", align: "right" },
              { key: "batch_timestamp", label: "Last batch", render: (r) => fmt.datetime(r.batch_timestamp) },
              { key: "num_input_rows", label: "Rows", align: "right", render: (r) => fmt.int(r.num_input_rows) },
              { key: "processed_rows_per_second", label: "Rows/s", align: "right", render: (r) => fmt.num(r.processed_rows_per_second, 0) },
              { key: "batch_duration_ms", label: "Duration", align: "right", render: (r) => `${fmt.num(Number(r.batch_duration_ms) / 1000, 1)} s` },
              { key: "watermark", label: "Watermark", render: (r) => (r.watermark ? fmt.datetime(r.watermark) : "—") },
              { key: "rows_dropped_by_watermark", label: "Dropped late", align: "right", render: (r) => fmt.int(r.rows_dropped_by_watermark) },
            ]} />}
          </Async>
        </Card>
        <Card title="Rows processed per minute" className="lg:col-span-2">
          {series.length ? <BarSeriesChart data={series} x="minute" xFormat={fmt.time} label="Rows per minute by query"
            series={[{ key: "bronze", label: "Bronze", format: fmt.int }, { key: "silver", label: "Silver", format: fmt.int },
              { key: "quarantine", label: "Quarantine", format: fmt.int }]} />
            : <div className="py-6 text-sm text-text-muted">No micro-batches in the last hour.</div>}
        </Card>
        <Card title="Prefect flow runs" className="lg:col-span-2">
          <Async state={flows} isEmpty={(d) => !d.length} emptyHint="Start orchestration: python -m nexusflow.stack up orchestration">
            {(d) => <DataTable rows={d} columns={[
              { key: "flow", label: "Flow" }, { key: "name", label: "Run" },
              { key: "state", label: "State", render: (r) => <StatusBadge status={String(r.state).toLowerCase()} label={String(r.state_name)} /> },
              { key: "start_time", label: "Started", render: (r) => fmt.datetime(r.start_time) },
              { key: "duration_s", label: "Duration", align: "right", render: (r) => `${fmt.num(r.duration_s, 0)} s` },
            ]} />}
          </Async>
        </Card>
      </div>
    </>
  );
}

interface DQ { latest: Row[]; runs: Row[]; daily: Row[] }

export function DataQuality() {
  const dq = useApi<DQ>("/api/v1/monitoring/data-quality", 30000);
  const canOperate = can(useAuth().session, "operate");
  const [running, setRunning] = useState(false);
  const [err, setErr] = useState<string>();
  const run = async () => {
    setRunning(true);
    try {
      await api.post("/api/v1/monitoring/data-quality/run");
      dq.reload();
    } catch (e) {
      setErr((e as ApiError).message);
    } finally {
      setRunning(false);
    }
  };
  return (
    <>
      <PageHeader title="Data quality" subtitle="Checks on the warehouse (freshness, invalid-record rate, required fields, payment integrity, lateness, volume). A failed check stops the warehouse pipeline before dbt.">
        {canOperate && <button onClick={run} disabled={running} className="inline-flex items-center gap-1 rounded-md bg-brand-strong px-3 py-1 text-sm font-medium text-black hover:bg-brand disabled:opacity-60">
          <Play size={14} aria-hidden /> {running ? "Running…" : "Run checks"}
        </button>}
      </PageHeader>
      {err && <ErrorState message={err} />}
      <Async state={dq} isEmpty={(d) => !d.latest.length} emptyHint="Run the checks once to see results.">
        {(d) => (
          <div className="grid gap-4 lg:grid-cols-2">
            <Card title="Latest result per check" className="lg:col-span-2">
              <DataTable rows={d.latest} columns={[
                { key: "check_name", label: "Check", render: (r) => String(r.check_name).replace(/_/g, " ") },
                { key: "status", label: "Status", render: (r) => <StatusBadge status={String(r.status)} /> },
                { key: "value", label: "Value", align: "right", render: (r) => fmt.num(r.value, 4) },
                { key: "warn_threshold", label: "Warn at", align: "right", render: (r) => fmt.num(r.warn_threshold, 3) },
                { key: "fail_threshold", label: "Fail at", align: "right", render: (r) => fmt.num(r.fail_threshold, 3) },
                { key: "checked_at", label: "Checked", render: (r) => fmt.datetime(r.checked_at) },
              ]} />
            </Card>
            <Card title="Valid vs rejected records per arrival day">
              <BarSeriesChart data={d.daily} x="arrival_date" xFormat={fmt.date} label="Valid and rejected records" stacked
                series={[{ key: "valid_records", label: "Valid", format: fmt.int }, { key: "rejected_records", label: "Rejected", color: "#d03b3b", format: fmt.int }]} />
            </Card>
            <Card title="Rejection reasons per day">
              <BarSeriesChart data={d.daily} x="arrival_date" xFormat={fmt.date} label="Rejection reasons" stacked
                series={[{ key: "missing_field", label: "Missing field", format: fmt.int }, { key: "invalid_timestamp", label: "Bad timestamp", format: fmt.int },
                  { key: "invalid_amount", label: "Bad amount", format: fmt.int }, { key: "other_errors", label: "Other", format: fmt.int }]} />
            </Card>
            <Card title="Check runs" className="lg:col-span-2">
              <DataTable rows={d.runs} columns={[
                { key: "checked_at", label: "When", render: (r) => fmt.datetime(r.checked_at) }, { key: "run_id", label: "Run" },
                { key: "result", label: "Result", render: (r) => <StatusBadge status={Number(r.failed) ? "fail" : Number(r.warned) ? "warn" : "ok"}
                  label={Number(r.failed) ? `${r.failed} failed` : Number(r.warned) ? `${r.warned} warnings` : "all passed"} /> },
                { key: "checks", label: "Checks", align: "right" },
              ]} />
            </Card>
          </div>
        )}
      </Async>
    </>
  );
}

export function Quarantine() {
  const q = useApi<{ reasons: Row[]; recent: Row[]; total: number }>("/api/v1/monitoring/quarantine?limit=50", 30000);
  const [open, setOpen] = useState<Row>();
  return (
    <>
      <PageHeader title="Quarantine" subtitle="Records rejected by validation, with every reason and the exact Kafka coordinates of the original record. Repairable records can be replayed from the dead-letter topic." />
      <Async state={q} isEmpty={(d) => !d.total} emptyHint="No rejected records. Nothing to fix.">
        {(d) => (
          <div className="grid gap-4 lg:grid-cols-2">
            <Card title={`Top reasons (${fmt.int(d.total)} records)`} className="lg:col-span-2">
              <BarSeriesChart horizontal data={d.reasons.slice(0, 10)} x="reason" label="Rejection reasons" height={340}
                categoryWidth={250} xFormat={(v) => { const t = String(v); return t.length > 40 ? `${t.slice(0, 39)}…` : t; }}
                series={[{ key: "records", label: "Records", color: "#d03b3b", format: fmt.int }]} />
            </Card>
            <Card title="Latest rejected records" subtitle="Select a row to see the raw payload" className="lg:col-span-2">
              <DataTable rows={d.recent} onRowClick={setOpen} columns={[
                { key: "kafka_ts", label: "Arrived", render: (r) => fmt.datetime(r.kafka_ts) },
                { key: "source", label: "Source", render: (r) => `${r.source_topic}[${r.source_partition}]@${r.source_offset}` },
                { key: "event_type", label: "Type", render: (r) => String(r.event_type ?? "—") },
                { key: "errors", label: "Errors", render: (r) => <span className="text-danger">{(r.errors as string[]).join("; ")}</span> },
              ]} />
              {open && (
                <pre className="mt-3 max-h-64 overflow-auto rounded-md bg-ink-2 p-3 text-xs text-text-muted">{String(open.raw_value)}</pre>
              )}
            </Card>
          </div>
        )}
      </Async>
    </>
  );
}

export function Alerts() {
  const [all, setAll] = useState(false);
  const a = useApi<Row[]>(`/api/v1/monitoring/alerts?include_acknowledged=${all}&limit=200`, 15000);
  const canOperate = can(useAuth().session, "operate");
  const ack = async (id: unknown) => {
    await api.post(`/api/v1/monitoring/alerts/${id}/ack`);
    a.reload();
  };
  return (
    <>
      <PageHeader title="Alerts" subtitle="Raised by data-quality checks, drift monitoring and the model registry.">
        <label className="flex items-center gap-2 text-xs text-text-muted">
          <input type="checkbox" checked={all} onChange={(e) => setAll(e.target.checked)} /> show acknowledged
        </label>
      </PageHeader>
      <Card>
        <Async state={a} isEmpty={(d) => !d.length} emptyHint="No open alerts.">
          {(d) => <DataTable rows={d} columns={[
            { key: "created_at", label: "Raised", render: (r) => fmt.datetime(r.created_at) },
            { key: "severity", label: "Severity", render: (r) => <StatusBadge status={String(r.severity)} /> },
            { key: "source", label: "Source" }, { key: "title", label: "Alert" },
            { key: "ack", label: "", render: (r) => r.acknowledged_at ? <span className="text-xs text-text-faint">acknowledged</span> : !canOperate ? null : (
              <button onClick={() => ack(r.id)} className="inline-flex items-center gap-1 rounded-md border border-ink-line px-2 py-0.5 text-xs hover:bg-ink-3">
                <Check size={12} aria-hidden /> Acknowledge
              </button>) },
          ]} />}
        </Async>
      </Card>
    </>
  );
}
