import { useState } from "react";
import { Check, Play } from "lucide-react";
import { api, ApiError, useApi } from "../lib/api";
import { can, useAuth } from "../lib/auth";
import { useLive } from "../lib/live";
import { fmt } from "../lib/format";
import { BarSeriesChart, LineSeriesChart } from "../components/charts";
import { Async, Card, DataTable, Disconnected, ErrorState, Loading, PageHeader, Select, Stat, StatusBadge, Updated,
  type Status } from "../components/ui";

type Row = Record<string, unknown>;

export function LiveStream() {
  const { snapshot, status, lastMessage } = useLive();
  const windows = useApi<{ windows: Row[]; time_basis: string }>("/api/v1/analytics/realtime-windows?limit=60", 30000);
  return (
    <>
      <PageHeader title="Event stream" subtitle="All records as they arrive in Kafka, live and replayed (processing time, pushed over a WebSocket every 2 s), next to Spark's event-time windows.">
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
          <Stat label="Live / replayed / synthetic" value={["live", "batch", "synthetic"].map((m) => fmt.compact(snapshot.totals[`mode_${m}`] ?? 0)).join(" / ")} hint="valid records by origin" />
          <Card title="Records per second" subtitle="Processing time (arrival at the API), last 5 minutes" className="lg:col-span-2">
            <LineSeriesChart data={snapshot.throughput} x="t" label="Records per second" area
              xFormat={(v) => fmt.time(new Date(Number(v) * 1000).toISOString())}
              series={[{ key: "records", label: "Records", format: fmt.int }]} />
          </Card>
          <Card title="Records per minute by type" subtitle="Processing time" className="lg:col-span-2">
            <BarSeriesChart data={snapshot.minutes} x="minute" label="Records per minute by type" xFormat={fmt.time} stacked
              series={[{ key: "page_edit", label: "Edits", format: fmt.int }, { key: "order_created", label: "Orders", format: fmt.int }, { key: "payment_completed", label: "Payments", format: fmt.int }, { key: "invalid", label: "Rejected", color: "#d03b3b", format: fmt.int }]} />
          </Card>
          <Card title="Event-time windows (Spark Gold)" subtitle={windows.data?.time_basis} className="lg:col-span-4">
            <Async state={windows} isEmpty={(d) => !d.windows.length} emptyHint="Windows appear once the 10-minute watermark passes them.">
              {(d) => <LineSeriesChart data={d.windows} x="window_start" label="Events per minute by event time" xFormat={fmt.time}
                series={[{ key: "events", label: "Events", format: fmt.int }, { key: "page_edits", label: "Edits", format: fmt.int }]} />}
            </Async>
          </Card>
          <Card title="Latest events" className="lg:col-span-4">
            <DataTable rows={snapshot.recent_events as unknown as Row[]} max={25} empty="Waiting for events…" columns={[
              { key: "event_timestamp", label: "Event time", render: (r) => fmt.datetime(r.event_timestamp) },
              { key: "event_type", label: "Type" }, { key: "data_mode", label: "Origin", render: (r) => String(r.data_mode ?? "—") },
              { key: "order_id", label: "Record", render: (r) => String(r.order_id ?? "—") },
              { key: "product_id", label: "Product", render: (r) => String(r.product_id ?? "—") },
              { key: "amount_usd", label: "Amount", align: "right", render: (r) => fmt.usd(r.amount_usd, true) },
              { key: "country", label: "Country", render: (r) => String(r.country ?? "—") },
            ]} />
          </Card>
        </div>
      )}
    </>
  );
}

const WINDOWS = [
  { value: 30, label: "Last 30 min" }, { value: 60, label: "Last hour" }, { value: 360, label: "Last 6 h" },
  { value: 1440, label: "Last 24 h" }, { value: 10080, label: "Last 7 days" },
];
const QUERIES = ["bronze", "silver", "quarantine"];

/** Rows of {minute, query_name, <field>} to one row per minute with a column per query. */
function byQuery(rows: Row[], field: string): Row[] {
  const byMinute = new Map<string, Row>();
  for (const r of rows) {
    const k = String(r.minute);
    byMinute.set(k, { ...(byMinute.get(k) ?? { minute: k }), [String(r.query_name)]: r[field] });
  }
  return [...byMinute.values()];
}

interface KafkaHistory { throughput: Row[]; lag: Row[]; topics: string[]; queries: string[]; source: string; step_s: number }
interface Timeline { counts: Record<string, number>; events: Row[] }

export function Pipeline() {
  const [minutes, setMinutes] = useState(60);
  const services = useApi<Row[]>("/api/v1/system/services", 10000);
  const components = useApi<Row[]>("/api/v1/monitoring/components", 15000);
  const streaming = useApi<{ queries: Row[]; series: Row[]; time_basis: string }>(`/api/v1/monitoring/streaming?minutes=${minutes}`, 15000);
  const kafka = useApi<{ topics: Row[] }>("/api/v1/monitoring/kafka", 15000);
  const history = useApi<KafkaHistory>(`/api/v1/monitoring/kafka/history?minutes=${Math.max(minutes, 5)}`, 30000);
  const timeline = useApi<Timeline>(`/api/v1/monitoring/timeline?hours=${Math.max(1, Math.ceil(minutes / 60))}`, 60000);
  const flows = useApi<Row[]>("/api/v1/monitoring/flows?limit=15", 20000);
  const rows = byQuery(streaming.data?.series ?? [], "rows");
  const batchMs = byQuery(streaming.data?.series ?? [], "avg_batch_ms");
  const epoch = (data: Row[]) => data.map((r) => ({ ...r, t: new Date(Number(r.t) * 1000).toISOString() }));
  return (
    <>
      <PageHeader title="Pipeline health" subtitle="Services, Kafka throughput and Spark's lag, streaming batch performance, Prefect runs, and the failure/recovery timeline.">
        <Select label="Window" value={minutes} onChange={setMinutes} options={WINDOWS} />
        <Updated at={streaming.updatedAt} loading={streaming.loading} />
      </PageHeader>
      <div className="grid gap-4 lg:grid-cols-2">
        <Card title="Pipeline stages" subtitle="Each measured when this page asks, not remembered" className="lg:col-span-2">
          <Async state={components}>
            {(d) => <DataTable rows={d} columns={[
              { key: "component", label: "Stage" },
              { key: "status", label: "State", render: (r) => <StatusBadge status={String(r.status)} label={String(r.status)} /> },
              { key: "detail", label: "Detail" },
              { key: "at", label: "Last activity", render: (r) => fmt.datetime(r.at) },
            ]} />}
          </Async>
        </Card>
        <Card title="Pipeline stages" subtitle="Measured each time this page asks" className="lg:col-span-2">
          <Async state={components}>
            {(d) => <DataTable rows={d} columns={[
              { key: "component", label: "Stage" },
              { key: "status", label: "State", render: (r) => <StatusBadge status={String(r.status)} label={String(r.status)} /> },
              { key: "detail", label: "Detail" },
              { key: "at", label: "Last activity", render: (r) => fmt.datetime(r.at) },
            ]} />}
          </Async>
        </Card>
        <Card title="Services">
          <Async state={services}>
            {(d) => <DataTable rows={d} columns={[
              { key: "service", label: "Service" },
              { key: "running", label: "State", render: (r) => r.running ? <StatusBadge status="running" label="running" />
                : r.optional ? <span className="text-xs text-text-faint">not started (distributed profile)</span>
                : <StatusBadge status="stopped" label="stopped" /> },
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
        <Card title="Kafka write throughput" subtitle="Records per second per topic (rate of end offsets over 5 min, from Prometheus)">
          <Async state={history} isEmpty={(d) => !d.throughput.length} emptyHint="No Prometheus samples in this window.">
            {(d) => <LineSeriesChart data={epoch(d.throughput)} x="t" xFormat={fmt.time} label="Kafka records per second" yFormat={fmt.compact}
              series={d.topics.map((t) => ({ key: t, label: t.replace("ecommerce.", ""), format: (v) => `${fmt.num(v, 1)}/s` }))} />}
          </Async>
        </Card>
        <Card title="Spark lag behind Kafka" subtitle="Records in the topics not yet processed, per query (from Prometheus)">
          <Async state={history} isEmpty={(d) => !d.lag.length} emptyHint="No lag samples in this window (is the streaming job running?).">
            {(d) => <LineSeriesChart data={epoch(d.lag)} x="t" xFormat={fmt.time} label="Spark lag in records" yFormat={fmt.compact}
              series={d.queries.map((q) => ({ key: q, label: q, format: fmt.int }))} />}
          </Async>
        </Card>
        <Card title="Micro-batch duration" subtitle="Average per minute; the trigger interval is the floor of end-to-end latency">
          {batchMs.length ? <LineSeriesChart data={batchMs} x="minute" xFormat={fmt.time} label="Batch duration by query"
            yFormat={(v) => `${fmt.num(v / 1000, 0)} s`}
            series={QUERIES.map((q) => ({ key: q, label: q, format: (v) => `${fmt.num(v / 1000, 1)} s` }))} />
            : <div className="py-6 text-sm text-text-muted">No micro-batches in this window.</div>}
        </Card>
        <Card title="Failures and recoveries" subtitle={timeline.data ? `${timeline.data.counts.failure ?? 0} failed flow runs · ${timeline.data.counts.recovery ?? 0} recoveries · ${timeline.data.counts.alert ?? 0} alerts` : undefined}>
          <Async state={timeline} isEmpty={(d) => !d.events.length} emptyHint="Nothing failed or recovered in this window.">
            {(d) => <DataTable rows={d.events} max={40} columns={[
              { key: "at", label: "When", render: (r) => fmt.datetime(r.at) },
              { key: "kind", label: "Event", render: (r) => <StatusBadge status={r.kind === "failure" ? "fail" : r.kind === "recovery" ? "ok" : String(r.severity) as Status} label={String(r.kind)} /> },
              { key: "component", label: "Component" },
              { key: "title", label: "What happened", render: (r) => <span className="text-xs">{String(r.title)}{r.detail ? ` (${String(r.detail)})` : ""}</span> },
            ]} />}
          </Async>
        </Card>
        <Card title="Rows processed per minute" className="lg:col-span-2">
          {rows.length ? <BarSeriesChart data={rows} x="minute" xFormat={fmt.time} label="Rows per minute by query"
            series={[{ key: "bronze", label: "Bronze", format: fmt.int }, { key: "silver", label: "Silver", format: fmt.int },
              { key: "quarantine", label: "Quarantine", format: fmt.int }]} />
            : <div className="py-6 text-sm text-text-muted">No micro-batches in this window.</div>}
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
