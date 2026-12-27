import { useState } from "react";
import { api, ApiError, useApi } from "../lib/api";
import { can, useAuth } from "../lib/auth";
import { fmt } from "../lib/format";
import { useLive } from "../lib/live";
import { BarSeriesChart, LineSeriesChart } from "../components/charts";
import { currentIndicator, ModeBadge, useSources, type SourceRow } from "../components/source";
import { Async, Card, DataTable, Disconnected, ErrorState, Loading, NoModel, noModel, PageHeader, Stat, StatusBadge } from "../components/ui";

type Row = Record<string, unknown>;
const signed = (v: unknown) => (typeof v === "number" ? `${v > 0 ? "+" : ""}${fmt.int(v)}` : "—");

export function LiveOperations() {
  const { snapshot, status } = useLive();
  const sources = useSources();
  const edits = useApi<Row[]>("/api/v1/analytics/edits?hours=48", 60000);
  const windows = useApi<{ windows: Row[]; time_basis: string }>("/api/v1/analytics/realtime-windows?limit=60&mode=live", 30000);
  const kafka = useApi<{ topics: Row[] }>("/api/v1/monitoring/kafka", 15000);
  const streaming = useApi<{ queries: Row[] }>("/api/v1/monitoring/streaming?minutes=15", 15000);
  const quality = useApi<{ totals: Row }>("/api/v1/monitoring/ingestion", 30000);
  const cur = sources.data?.current;
  const silver = streaming.data?.queries.find((q) => q.query_name === "silver");
  return (
    <>
      <PageHeader title="Live operations" subtitle="Edits to six Wikipedias as they happen: real public events, not purchases or payments. Received over Wikimedia's event stream, validated, and processed by Kafka and Spark.">
        <ModeBadge mode={currentIndicator(sources.data, Boolean(sources.error))} />
      </PageHeader>
      {status === "closed" && <Disconnected />}
      {!snapshot ? <Loading label="Connecting to the live feed…" /> : (
        <div className="grid grid-cols-2 gap-3 lg:grid-cols-4">
          <Stat label="Live throughput" value={`${fmt.num(snapshot.live_records_per_second_1m, 1)}/s`} hint="live records in Kafka, last minute" />
          <Stat label="Event age on arrival" value={snapshot.live_delay_s.p50 === null ? "—" : `${fmt.num(snapshot.live_delay_s.p50, 1)} s`}
            hint={snapshot.live_delay_s.p95 === null ? "no live events yet" : `p95 ${fmt.num(snapshot.live_delay_s.p95, 1)} s, last ${snapshot.live_delay_s.events}`} />
          <Stat label="Received from source" value={fmt.compact(cur?.received)} hint={`${fmt.compact(cur?.filtered)} outside the configured wikis`} />
          <Stat label="Published to Kafka" value={fmt.compact(cur?.published)} hint={`${fmt.int(cur?.reconnects)} reconnects`} />
          <Stat label="Spark batch time" value={silver ? `${fmt.num(Number(silver.batch_duration_ms) / 1000, 1)} s` : "—"}
            hint={silver ? `${fmt.int(silver.num_input_rows)} records in the last batch` : streaming.data ? "streaming job not running" : streaming.error ? "state unknown" : "loading"} />
          <Stat label="Rejected, 24 h" value={fmt.int(quality.data?.totals.rejected)} hint={quality.data ? `${fmt.int(quality.data.totals.duplicates)} duplicates removed` : quality.error ? "state unknown" : "loading"} />
          <Stat label="Late, 24 h" value={fmt.int(quality.data?.totals.late)} hint="arrived over 10 min after the event" />
          <Stat label="Edits scored" value={fmt.int(snapshot.totals.edits_scored ?? 0)}
            hint={snapshot.scoring_error ? "scoring unavailable, see below" : `${fmt.int(snapshot.totals.edits_flagged ?? 0)} flagged since ${fmt.time(snapshot.since)}`} />
          {snapshot.scoring_error && !noModel(snapshot.scoring_error) && <div className="col-span-2 lg:col-span-4"><ErrorState message={`Live scoring: ${snapshot.scoring_error}`} /></div>}
          <Card title="Live records per second" subtitle="Arrival in Kafka, last 5 minutes" className="col-span-2">
            <LineSeriesChart data={snapshot.throughput} x="t" label="Live records per second" area height={220}
              xFormat={(v) => fmt.time(new Date(Number(v) * 1000).toISOString())} series={[{ key: "live", label: "Live records", format: fmt.int }]} />
          </Card>
          <Card title="Edits per minute" subtitle="Spark Gold, event time; a minute appears once its 10-minute watermark has passed" className="col-span-2">
            <Async state={windows} isEmpty={(d) => !d.windows.length} emptyHint="The first windows appear about 12 minutes after the stream starts.">
              {(d) => <LineSeriesChart data={d.windows} x="window_start" label="Edits per minute" height={220} xFormat={fmt.time}
                series={[{ key: "page_edits", label: "Edits", format: fmt.int }]} />}
            </Async>
          </Card>
          <Card title="Sources" subtitle="Progress stored after Kafka acknowledged each batch" className="col-span-2 lg:col-span-4">
            <Async state={sources} isEmpty={(d) => !d.sources.length} emptyHint="Start one: python -m nexusflow.stack up ingest">
              {(d) => <DataTable<SourceRow> rows={d.sources} columns={[
                { key: "source", label: "Source" },
                { key: "indicator", label: "State", render: (r) => <ModeBadge mode={r.indicator} /> },
                { key: "last_success_at", label: "Last ingestion", render: (r) => fmt.datetime(r.last_success_at) },
                { key: "received", label: "Received", align: "right", render: (r) => fmt.int(r.received) },
                { key: "published", label: "Published", align: "right", render: (r) => fmt.int(r.published) },
                { key: "last_error", label: "Last error", render: (r) => r.last_error ? <span className="text-xs text-text-muted">{r.last_error} ({fmt.datetime(r.last_error_at)})</span> : "—" },
              ]} />}
            </Async>
          </Card>
          <Card title="Edits per wiki, last 48 h" subtitle="From the warehouse (dbt), live records" className="col-span-2">
            <Async state={edits} isEmpty={(d) => !d.length} emptyHint="Appears after the next warehouse run.">
              {(d) => <BarSeriesChart data={d} x="wiki" label="Edits per wiki" height={220} horizontal series={[{ key: "edits", label: "Edits", format: fmt.int }]} />}
            </Async>
          </Card>
          <Card title="Kafka topics" subtitle="Records currently retained" className="col-span-2">
            <Async state={kafka}>
              {(d) => <DataTable rows={d.topics} columns={[{ key: "topic", label: "Topic" },
                { key: "messages", label: "Records", align: "right", render: (r) => fmt.int(r.messages) }]} />}
            </Async>
          </Card>
          <Card title="Latest live events" className="col-span-2 lg:col-span-4">
            <DataTable rows={(snapshot.recent_events as unknown as Row[]).filter((e) => e.data_mode === "live")} max={15} empty="Waiting for live events…" columns={[
              { key: "event_timestamp", label: "Event time", render: (r) => fmt.datetime(r.event_timestamp) },
              { key: "event_type", label: "Type" }, { key: "wiki", label: "Wiki", render: (r) => String(r.wiki ?? "—") },
              { key: "title", label: "Page", render: (r) => <span className="line-clamp-1 max-w-md break-all">{String(r.title ?? r.order_id ?? "—")}</span> },
              { key: "user_kind", label: "Author", render: (r) => String(r.user_kind ?? "—") },
              { key: "delta", label: "Bytes", align: "right", render: (r) => r.new_len == null ? "—" : signed(Number(r.new_len) - Number(r.old_len ?? 0)) },
            ]} />
          </Card>
        </div>
      )}
    </>
  );
}

interface Outcomes {
  live: { predictions: number; confirmed_reverted: number; confirmed_and_flagged: number; flagged: number; matured: number; awaiting_outcome: number; maturity_hours: number } | null;
  performance: { model_version: string; sample_rows: number; created_at: string; summary: Record<string, number> } | null;
}

export function EditRisk() {
  const { snapshot, status } = useLive();
  const { session } = useAuth();
  const sources = useSources();
  const recent = useApi<Row[]>("/api/v1/predictions/recent?model=edit-revert-risk&limit=40", 5000);
  const outcomes = useApi<Outcomes>("/api/v1/outcomes/summary", 30000);
  const [message, setMessage] = useState<{ ok: boolean; text: string }>();
  const mayJudge = can(session, "operate");
  const submit = async (id: string, outcome: boolean) => {
    try {
      await api.post("/api/v1/outcomes", { model: "edit-revert-risk", entity_id: id, outcome });
      setMessage({ ok: true, text: `Recorded: ${id} was ${outcome ? "reverted" : "kept"}.` });
      recent.reload();
    } catch (e) {
      setMessage({ ok: false, text: (e as ApiError).message });
    }
  };
  return (
    <>
      <PageHeader title="Edit risk" subtitle="Probability that an English Wikipedia article edit will be reverted, computed as the edit arrives. A prediction is not a finding: the outcome is known only when somebody reverts the edit, or nobody has after 72 hours.">
        <ModeBadge mode={currentIndicator(sources.data, Boolean(sources.error))} />
      </PageHeader>
      {status === "closed" && <Disconnected />}
      {message && (message.ok ? <div className="mb-3 text-sm text-brand" role="status">{message.text}</div> : <div className="mb-3"><ErrorState message={message.text} /></div>)}
      <Async state={outcomes}>
        {(d) => (
          <div className="mb-4 grid grid-cols-2 gap-3 lg:grid-cols-4">
            <Stat label="Live predictions" value={fmt.int(d.live?.predictions ?? 0)} hint={`${fmt.int(d.live?.flagged ?? 0)} flagged, 14 days`} />
            <Stat label="Confirmed reverted" value={fmt.int(d.live?.confirmed_reverted ?? 0)} hint={`${fmt.int(d.live?.confirmed_and_flagged ?? 0)} of them had been flagged`} />
            <Stat label="Outcome still open" value={fmt.int(d.live?.awaiting_outcome ?? 0)} hint={`edits younger than ${d.live?.maturity_hours ?? 72} h`} />
            {d.performance
              ? <Stat label="Live PR-AUC" value={fmt.num(d.performance.summary.pr_auc, 3)} hint={`${fmt.num(d.performance.summary.lift, 1)}x the revert rate, ${fmt.int(d.performance.sample_rows)} final outcomes`} />
              : <Stat label="Live accuracy" value="Not measured yet" hint="needs 500 predictions with a final outcome" />}
          </div>
        )}
      </Async>
      <div className="grid gap-4 lg:grid-cols-2">
        <Card title="Flagged just now" subtitle="At or above the model's decision threshold">
          {!snapshot ? <Loading /> : snapshot.scoring_error ? (noModel(snapshot.scoring_error) ? <NoModel /> : <ErrorState message={snapshot.scoring_error} />) : (
            <DataTable rows={snapshot.recent_risky_edits as unknown as Row[]} max={15} empty="Nothing flagged since the API started" columns={[
              { key: "title", label: "Page", render: (r) => <span className="line-clamp-1 break-all">{String(r.title)}</span> },
              { key: "user_kind", label: "Author" }, { key: "delta", label: "Bytes", align: "right", render: (r) => signed(r.delta) },
              { key: "score", label: "Risk", align: "right", render: (r) => fmt.pct(r.score, 0) },
            ]} />
          )}
        </Card>
        <Card title="Latest predictions and outcomes" subtitle={mayJudge ? "You can record what happened to an edit" : "Reviewers can record outcomes"}>
          <Async state={recent} isEmpty={(d) => !d.length} emptyHint="Predictions appear while the API runs and a champion model is registered.">
            {(d) => <DataTable rows={d} max={15} columns={[
              { key: "page_id", label: "Page", render: (r) => <span className="line-clamp-1 break-all">{String(r.page_id ?? r.entity_id).replace(/^enwiki:/, "")}</span> },
              { key: "score", label: "Risk", align: "right", render: (r) => fmt.pct(r.score, 0) },
              { key: "label", label: "Outcome", render: (r) => r.label === null ? <span className="text-text-faint">open</span>
                : <StatusBadge status={r.label ? "alert" : "ok"} label={r.label ? "reverted" : "kept"} /> },
              ...(mayJudge ? [{ key: "judge", label: "", render: (r: Row) => r.label !== null ? null : (
                <span className="flex gap-1">
                  {[true, false].map((o) => (
                    <button key={String(o)} onClick={() => submit(String(r.entity_id), o)} className="rounded border border-ink-line px-1.5 text-xs hover:bg-ink-3"
                      aria-label={`Record ${String(r.entity_id)} as ${o ? "reverted" : "kept"}`}>{o ? "reverted" : "kept"}</button>
                  ))}
                </span>) }] : []),
            ]} />}
          </Async>
        </Card>
      </div>
    </>
  );
}
