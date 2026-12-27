import type { ReactNode } from "react";
import { AlertOctagon, AlertTriangle, CheckCircle2, Inbox, Info, Loader2, RefreshCw, WifiOff } from "lucide-react";
import type { ApiState } from "../lib/api";
import { fmt } from "../lib/format";

/* Chart palette, validated for the dark surface (categorical, fixed order: never cycled or re-ranked). */
export const SERIES = ["#1f9d4c", "#3987e5", "#c98500", "#9085e9"] as const;
export const FRAUD_RED = "#d03b3b"; // reserved: fraud, failures, critical states only
export const GRID = "#2a302d";
export const AXIS = "#9aa59f";

export function PageHeader({ title, subtitle, children }: { title: string; subtitle?: string; children?: ReactNode }) {
  return (
    <header className="mb-6 flex flex-wrap items-end justify-between gap-3">
      <div>
        <h1 className="text-2xl font-semibold tracking-tight">{title}</h1>
        {subtitle && <p className="mt-1 max-w-3xl text-sm text-text-muted">{subtitle}</p>}
      </div>
      {children && <div className="flex flex-wrap items-center gap-2">{children}</div>}
    </header>
  );
}

export function Card({ title, subtitle, action, children, className = "" }: {
  title?: string; subtitle?: string; action?: ReactNode; children: ReactNode; className?: string;
}) {
  return (
    <section className={`rounded-xl border border-ink-line bg-ink-1 p-4 ${className}`}>
      {(title || action) && (
        <div className="mb-3 flex items-start justify-between gap-2">
          <div>
            {title && <h2 className="text-sm font-medium text-text">{title}</h2>}
            {subtitle && <p className="text-xs text-text-faint">{subtitle}</p>}
          </div>
          {action}
        </div>
      )}
      {children}
    </section>
  );
}

export function Stat({ label, value, hint, trend, invertTrend = false }: {
  label: string; value: ReactNode; hint?: string; trend?: number; invertTrend?: boolean;
}) {
  const good = trend === undefined ? undefined : invertTrend ? trend < 0 : trend >= 0;
  return (
    <div className="rounded-xl border border-ink-line bg-ink-1 p-4">
      <div className="text-xs uppercase tracking-wide text-text-faint">{label}</div>
      <div className="num mt-1 text-2xl font-semibold">{value}</div>
      <div className="mt-1 flex items-center gap-2 text-xs">
        {trend !== undefined && (
          <span className={good ? "text-brand" : "text-danger"}>
            {trend >= 0 ? "▲" : "▼"} {fmt.pct(Math.abs(trend))}
          </span>
        )}
        {hint && <span className="text-text-faint">{hint}</span>}
      </div>
    </div>
  );
}

export type Status = "ok" | "pass" | "good" | "warn" | "warning" | "fail" | "alert" | "critical" | "error" | "info"
  | "running" | "stopped" | string;

const STATUS: Record<string, { cls: string; icon: typeof CheckCircle2; label: string }> = {
  good: { cls: "bg-brand-soft text-brand border-brand/40", icon: CheckCircle2, label: "OK" },
  warn: { cls: "bg-warn-soft text-warn border-warn/40", icon: AlertTriangle, label: "Warning" },
  bad: { cls: "bg-danger-soft text-danger border-danger/40", icon: AlertOctagon, label: "Critical" },
  info: { cls: "bg-ink-3 text-text-muted border-ink-line", icon: Info, label: "Info" },
};

function tone(s: Status): keyof typeof STATUS {
  const v = String(s).toLowerCase();
  if (["ok", "pass", "good", "running", "completed", "approve", "champion", "true"].includes(v)) return "good";
  if (["warn", "warning", "pending", "scheduled", "challenger"].includes(v)) return "warn";
  if (["fail", "failed", "alert", "critical", "error", "crashed", "stopped", "review", "fraud"].includes(v)) return "bad";
  return "info";
}

/** Status is never conveyed by colour alone: every badge has an icon and a text label. */
export function StatusBadge({ status, label }: { status: Status; label?: string }) {
  const t = STATUS[tone(status)];
  const Icon = t.icon;
  return (
    <span className={`inline-flex items-center gap-1 rounded-full border px-2 py-0.5 text-xs font-medium ${t.cls}`}>
      <Icon size={12} aria-hidden />
      {label ?? String(status)}
    </span>
  );
}

export function Loading({ label = "Loading…" }: { label?: string }) {
  return (
    <div className="flex items-center gap-2 py-10 text-sm text-text-muted" role="status">
      <Loader2 className="animate-spin" size={16} aria-hidden /> {label}
    </div>
  );
}

export function Empty({ title = "No data yet", hint }: { title?: string; hint?: string }) {
  return (
    <div className="flex flex-col items-center justify-center gap-2 py-10 text-center text-sm text-text-muted">
      <Inbox size={22} aria-hidden />
      <div className="font-medium text-text">{title}</div>
      {hint && <div className="max-w-md text-xs">{hint}</div>}
    </div>
  );
}

export function ErrorState({ message, onRetry }: { message: string; onRetry?: () => void }) {
  return (
    <div className="flex flex-col items-start gap-3 rounded-lg border border-danger/40 bg-danger-soft p-4 text-sm" role="alert">
      <div className="flex items-center gap-2 font-medium text-danger">
        <AlertOctagon size={16} aria-hidden /> Could not load this data
      </div>
      <div className="text-text-muted">{message}</div>
      {onRetry && (
        <button onClick={onRetry} className="inline-flex items-center gap-1 rounded-md border border-ink-line px-3 py-1 text-xs hover:bg-ink-3">
          <RefreshCw size={12} aria-hidden /> Retry
        </button>
      )}
    </div>
  );
}

export function Disconnected({ detail }: { detail?: string }) {
  return (
    <div className="mb-4 flex items-center gap-2 rounded-lg border border-warn/40 bg-warn-soft px-4 py-2 text-sm text-warn" role="status">
      <WifiOff size={16} aria-hidden /> Live connection lost — reconnecting automatically. {detail}
    </div>
  );
}

export const noModel = (message: string) => /no champion version/.test(message);

/** A model that did not pass its quality gate, or is not trained yet, is a state and not a malfunction. */
export function NoModel() {
  return <Empty title="No model in service" hint="No trained version has passed its quality gate yet. The Model registry page shows why." />;
}

/** Renders loading / error / empty states around a request, or the children with its data. */
export function Async<T>({ state, children, isEmpty, emptyHint }: {
  state: ApiState<T>; children: (data: T) => ReactNode; isEmpty?: (data: T) => boolean; emptyHint?: string;
}) {
  if (state.error && state.data === undefined && noModel(state.error.message)) return <NoModel />;
  if (state.error && state.data === undefined && state.error.status === 503 && /start the observability group/.test(state.error.message)) {
    return <Empty title="Prometheus is not running" hint="This history is optional. Start it with: python -m nexusflow.stack up observability" />;
  }
  if (state.error && state.data === undefined) return <ErrorState message={state.error.message} onRetry={state.reload} />;
  if (state.data === undefined) return <Loading />;
  if (isEmpty?.(state.data)) return <Empty hint={emptyHint} />;
  return (
    <>
      {state.error && <div className="mb-2 text-xs text-warn">Refresh failed ({state.error.message}); showing the last data.</div>}
      {children(state.data)}
    </>
  );
}

export interface Column<T> {
  key: string;
  label: string;
  render?: (row: T) => ReactNode;
  align?: "left" | "right";
}

export function DataTable<T extends Record<string, unknown>>({ rows, columns, empty, onRowClick, max = 500 }: {
  rows: T[]; columns: Column<T>[]; empty?: string; onRowClick?: (row: T) => void; max?: number;
}) {
  if (!rows.length) return <Empty title={empty ?? "Nothing to show"} />;
  return (
    <div className="overflow-x-auto">
      <table className="w-full text-sm">
        <thead>
          <tr className="border-b border-ink-line text-xs uppercase tracking-wide text-text-faint">
            {columns.map((c) => (
              <th key={c.key} className={`px-2 py-2 font-medium ${c.align === "right" ? "text-right" : "text-left"}`}>{c.label}</th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.slice(0, max).map((r, i) => (
            <tr key={i} onClick={onRowClick ? () => onRowClick(r) : undefined}
              className={`border-b border-ink-line/60 ${onRowClick ? "cursor-pointer hover:bg-ink-2" : ""}`}>
              {columns.map((c) => (
                <td key={c.key} className={`num px-2 py-1.5 ${c.align === "right" ? "text-right" : ""}`}>
                  {c.render ? c.render(r) : String(r[c.key] ?? "—")}
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

export function Select<T extends string | number>({ value, onChange, options, label }: {
  value: T; onChange: (v: T) => void; options: { value: T; label: string }[]; label: string;
}) {
  return (
    <label className="flex items-center gap-2 text-xs text-text-muted">
      {label}
      <select value={value} onChange={(e) => onChange((typeof value === "number" ? Number(e.target.value) : e.target.value) as T)}
        className="rounded-md border border-ink-line bg-ink-2 px-2 py-1 text-sm text-text">
        {options.map((o) => <option key={String(o.value)} value={o.value}>{o.label}</option>)}
      </select>
    </label>
  );
}

/** "Last N days" presets plus an explicit from/to range (UTC dates). */
export interface DateRange { days: number; start?: string; end?: string }

export function rangeQuery(r: DateRange): string {
  if (!r.start && !r.end) return `days=${r.days}`;
  return [r.start && `start=${r.start}`, r.end && `end=${r.end}`].filter(Boolean).join("&");
}

export function DateRangePicker({ value, onChange, presets = [7, 14, 30, 90] }: {
  value: DateRange; onChange: (r: DateRange) => void; presets?: number[];
}) {
  const custom = Boolean(value.start || value.end);
  const input = "rounded-md border border-ink-line bg-ink-2 px-2 py-1 text-sm text-text [color-scheme:dark]";
  return (
    <div className="flex flex-wrap items-center gap-2 text-xs text-text-muted" role="group" aria-label="Date range">
      {presets.map((d) => (
        <button key={d} type="button" onClick={() => onChange({ days: d })} aria-pressed={!custom && value.days === d}
          className={`rounded-md border px-2 py-1 ${!custom && value.days === d
            ? "border-brand/60 bg-brand-soft text-brand" : "border-ink-line text-text-muted hover:text-text"}`}>
          {d} d
        </button>
      ))}
      <input type="date" aria-label="From" className={input} value={value.start ?? ""}
        onChange={(e) => onChange({ ...value, start: e.target.value || undefined })} />
      <span>to</span>
      <input type="date" aria-label="To" className={input} value={value.end ?? ""}
        onChange={(e) => onChange({ ...value, end: e.target.value || undefined })} />
    </div>
  );
}

export function Updated({ at, loading }: { at?: number; loading?: boolean }) {
  return <span className="text-xs text-text-faint">{loading ? "refreshing…" : `updated ${fmt.ago(at)}`}</span>;
}
