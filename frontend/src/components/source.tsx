import { useApi } from "../lib/api";
import { fmt } from "../lib/format";

export type Indicator = "LIVE" | "BATCH" | "SYNTHETIC" | "DISCONNECTED" | "DEGRADED" | "NOT CONFIGURED" | "CONNECTING";

export interface SourceRow {
  [k: string]: unknown;
  source: string; mode: string; status: string; indicator: Indicator; last_success_at: string | null; last_event_at: string | null;
  last_error: string | null; last_error_at: string | null; received: number; published: number; filtered: number;
  failed: number; reconnects: number;
}
export interface Sources { mode: "live" | "batch" | "synthetic"; configured_source: string; current: SourceRow | null; sources: SourceRow[] }

const TONE: Record<Indicator, string> = {
  LIVE: "border-brand/50 bg-brand-soft text-brand",
  BATCH: "border-ink-line bg-ink-3 text-text-muted",
  SYNTHETIC: "border-warn/50 bg-warn-soft text-warn",
  DISCONNECTED: "border-danger/50 bg-danger-soft text-danger",
  DEGRADED: "border-warn/50 bg-warn-soft text-warn",
  CONNECTING: "border-ink-line bg-ink-3 text-text-muted",
  "NOT CONFIGURED": "border-ink-line bg-ink-3 text-text-muted",
};

/** How the data on screen entered the platform. Always text, never colour alone. */
export function ModeBadge({ mode }: { mode: Indicator }) {
  return (
    <span data-mode={mode} className={`inline-flex items-center rounded border px-2 py-0.5 text-[11px] font-semibold tracking-wide ${TONE[mode]}`}>
      {mode}
    </span>
  );
}

export function useSources() {
  return useApi<Sources>("/api/v1/sources", 5000);
}

/** State of the platform's own source. An unreachable API must not leave an old LIVE badge standing. */
export function currentIndicator(d: Sources | undefined, failed: boolean): Indicator {
  if (failed) return "DISCONNECTED";
  if (!d) return "CONNECTING"; // the first answer is on its way
  if (d.mode === "synthetic") return "SYNTHETIC";
  if (d.mode === "batch") return "BATCH";
  return d.current?.indicator ?? "DISCONNECTED";
}

/** On every page: which source feeds the platform and whether it is connected; on failure the error and last success. */
export function SourceBar() {
  const s = useSources();
  if (!s.data && !s.error) return null;
  const mode = currentIndicator(s.data, Boolean(s.error));
  const cur = s.data?.current;
  return (
    <div className="flex flex-wrap items-center gap-x-3 gap-y-1 border-b border-ink-line px-4 py-2 text-xs text-text-muted lg:px-8" aria-label="Data source">
      <ModeBadge mode={mode} />
      <span className="text-text">{s.data?.configured_source ?? "source unknown"}</span>
      {mode === "DISCONNECTED" ? (
        <span className="text-danger" role="status">
          {s.error ? s.error.message : cur?.last_error ?? "the source has not connected yet"}
          {" · last successful ingestion "}{cur?.last_success_at ? fmt.datetime(cur.last_success_at) : "never"}
        </span>
      ) : mode === "SYNTHETIC" ? <span className="text-warn">generated test data, not real activity</span>
        : cur && <span>last ingested {fmt.datetime(cur.last_success_at)}</span>}
    </div>
  );
}

/** Heads the pages built on the replayed datasets, so nobody reads them as current business. */
export function BatchNotice() {
  const s = useSources();
  if (s.data?.mode === "synthetic") {
    return <Notice mode="SYNTHETIC">Generated test data. None of these figures describe real activity.</Notice>;
  }
  return (
    <Notice mode="BATCH">
      Real transactions of a UK online retailer (UCI Online Retail II, 2009–2011), replayed with shifted dates. Not live, and not your store.
    </Notice>
  );
}

function Notice({ mode, children }: { mode: Indicator; children: string }) {
  return (
    <div className="mb-4 flex flex-wrap items-center gap-2 rounded-lg border border-ink-line bg-ink-1 px-3 py-2 text-xs text-text-muted">
      <ModeBadge mode={mode} /> <span>{children}</span>
    </div>
  );
}
