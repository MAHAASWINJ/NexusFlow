import { useState } from "react";
import { Play, Undo2 } from "lucide-react";
import { api, ApiError, useApi } from "../lib/api";
import { can, useAuth } from "../lib/auth";
import { fmt } from "../lib/format";
import { BarSeriesChart, LineSeriesChart } from "../components/charts";
import { Async, Card, DataTable, ErrorState, FRAUD_RED, PageHeader, Select, SERIES, StatusBadge, Updated } from "../components/ui";

type Row = Record<string, unknown>;

interface ModelVersion {
  version: string; run_id: string; created_at: number; aliases: string[]; model_type: string | null;
  metrics: Record<string, number>; threshold: number; promotion: { promoted?: boolean; reason?: string };
}
interface RegisteredModel { name: string; aliases: Record<string, string>; versions: ModelVersion[] }

/** What each model learned from; "fraud-detector" exists only with the test generator. */
const MODEL_DATA: Record<string, string> = {
  "edit-revert-risk": "Wikipedia edits, scored live", "card-fraud-detector": "European card payments, 2013 (ULB)",
  "purchase-propensity": "UK online retailer, 2009–2011 (UCI)", "fraud-detector": "generated test data",
};

interface VersionDetails {
  version: string; model_type: string | null; threshold: number; metrics: Record<string, number>;
  training: Record<string, string>; promotion: { promoted?: boolean; reason?: string };
  calibration: { bin: string; n: number; mean_score: number; positive_rate: number }[] | null;
}

// Lower is better for these; everything else compared here is higher-is-better.
const LOWER_BETTER = new Set(["test_false_positive_rate", "test_brier", "test_ece", "val_brier", "val_ece"]);
const COMPARED = ["test_pr_auc", "test_roc_auc", "test_precision", "test_recall", "test_f1", "test_false_positive_rate", "test_brier", "test_ece",
  "val_pr_auc", "test_precision_at_top10pct"];

/** Two versions of one registered model side by side, with their reliability curves. */
function CompareVersions({ model }: { model: RegisteredModel }) {
  const ids = model.versions.map((v) => String(v.version));
  const champion = String(model.aliases.champion ?? ids[0]);
  const [a, setA] = useState(champion);
  const [b, setB] = useState(ids.find((v) => v !== champion) ?? champion);
  const cmp = useApi<{ versions: VersionDetails[] }>(
    ids.length > 1 ? `/api/v1/models/${encodeURIComponent(model.name)}/compare?a=${a}&b=${b}` : null);
  if (ids.length < 2) return null;
  const options = ids.map((v) => ({ value: v, label: `v${v}${v === champion ? " (champion)" : ""}` }));
  return (
    <Card title={`Compare ${model.name} versions`} subtitle="Metrics are each version's own test window; the promotion gate re-scores the champion on the challenger's window"
      action={<div className="flex gap-3"><Select label="A" value={a} onChange={setA} options={options} /><Select label="B" value={b} onChange={setB} options={options} /></div>}>
      <Async state={cmp}>
        {(d) => {
          const [va, vb] = d.versions;
          const rows: Row[] = [
            { metric: "model", a: va.model_type ?? "—", b: vb.model_type ?? "—" },
            { metric: "decision threshold", a: fmt.num(va.threshold, 3), b: fmt.num(vb.threshold, 3) },
            ...COMPARED.filter((k) => k in va.metrics || k in vb.metrics).map((k) => {
              const x = va.metrics[k], y = vb.metrics[k];
              const better = x === undefined || y === undefined || x === y ? null : (LOWER_BETTER.has(k) ? x < y : x > y) ? "A" : "B";
              return { metric: k.replace("test_", "test ").replace("val_", "validation ").replaceAll("_", " "),
                a: fmt.num(x, 4), b: fmt.num(y, 4), better };
            }),
            ...["dataset_sha256", "config_sha256", "train_rows", "test_rows", "test_starts_at", "split_date"]
              .filter((k) => va.training[k] || vb.training[k])
              .map((k) => ({ metric: k.replaceAll("_", " "), a: va.training[k] ?? "not recorded", b: vb.training[k] ?? "not recorded" })),
          ];
          const curve = (va.calibration ?? vb.calibration ?? []).map((c, i) => ({
            bin: c.bin,
            ideal: (i + 0.5) / 10,
            a: va.calibration?.[i]?.positive_rate,
            b: vb.calibration?.[i]?.positive_rate,
          }));
          return (
            <div className="grid gap-4 lg:grid-cols-2">
              <DataTable rows={rows} columns={[
                { key: "metric", label: "" },
                { key: "a", label: `v${va.version}`, align: "right" },
                { key: "b", label: `v${vb.version}`, align: "right" },
                { key: "better", label: "Better", render: (r) => r.better ? <StatusBadge status="ok" label={String(r.better)} /> : null },
              ]} />
              {curve.length ? (
                <div>
                  <div className="mb-1 text-xs text-text-muted">Reliability: observed positive rate per score bin (test window). On the grey diagonal, scores are calibrated.</div>
                  <LineSeriesChart data={curve} x="bin" label="Reliability curves" yFormat={(v) => fmt.pct(v, 0)}
                    series={[
                      { key: "ideal", label: "perfectly calibrated", color: "#6b756f", format: (v) => fmt.pct(v, 0) },
                      ...(va.calibration ? [{ key: "a", label: `v${va.version}`, color: SERIES[0], format: (v: number) => fmt.pct(v, 1) }] : []),
                      ...(vb.calibration ? [{ key: "b", label: `v${vb.version}`, color: SERIES[1], format: (v: number) => fmt.pct(v, 1) }] : []),
                    ]} />
                  {(!va.calibration || !vb.calibration) && <div className="text-xs text-text-faint">
                    v{!va.calibration ? va.version : vb.version} was trained before reliability curves were recorded.</div>}
                </div>
              ) : <div className="py-6 text-sm text-text-muted">Neither version recorded a reliability curve (trained before calibration was logged).</div>}
            </div>
          );
        }}
      </Async>
    </Card>
  );
}

export function Models() {
  const m = useApi<RegisteredModel[]>("/api/v1/models", 30000);
  const { session } = useAuth();
  const isAdmin = can(session, "admin");
  const [msg, setMsg] = useState<{ ok: boolean; text: string }>();

  const promote = async (name: string, version: string) => {
    if (!confirm(`Promote ${name} v${version} to champion? The API serves it within a minute.`)) return;
    try {
      await api.post(`/api/v1/models/${encodeURIComponent(name)}/promote`, { version });
      setMsg({ ok: true, text: `${name} v${version} is now champion.` });
      m.reload();
    } catch (e) {
      setMsg({ ok: false, text: (e as ApiError).message });
    }
  };

  const rollback = async (name: string) => {
    if (!confirm(`Roll ${name} back to its previous champion? The API serves it within a minute.`)) return;
    try {
      const r = await api.post<{ champion: string }>(`/api/v1/models/${encodeURIComponent(name)}/rollback`, {});
      setMsg({ ok: true, text: `${name} rolled back: v${r.champion} is champion again.` });
      m.reload();
    } catch (e) {
      setMsg({ ok: false, text: (e as ApiError).message });
    }
  };

  return (
    <>
      <PageHeader title="Model registry" subtitle="MLflow registered models. The API serves the version behind the champion alias; training promotes a challenger only when it passes the promotion gates in configs/ml (metric floor, calibration, and beating the champion on the same holdout set). Every champion change is recorded, so it can be rolled back.">
        <Updated at={m.updatedAt} loading={m.loading} />
      </PageHeader>
      {msg && (msg.ok ? <div className="mb-3 text-sm text-brand">{msg.text}</div> : <ErrorState message={msg.text} />)}
      <Async state={m} isEmpty={(d) => !d.length} emptyHint="Train the models: python -m nexusflow.ml.train_edits, train_cards and train_purchase.">
        {(d) => (
          <div className="space-y-4">
            {d.map((rm) => (
              <Card key={rm.name} title={rm.name} subtitle={`champion v${rm.aliases.champion ?? "—"} · challenger v${rm.aliases.challenger ?? "—"}`}
                action={isAdmin && rm.aliases.champion ? (
                  <button onClick={() => rollback(rm.name)}
                    className="inline-flex items-center gap-1 rounded-md border border-danger/50 px-2 py-0.5 text-xs text-danger hover:bg-danger-soft">
                    <Undo2 size={12} aria-hidden /> Roll back
                  </button>) : undefined}>
                <DataTable rows={rm.versions as unknown as Row[]} columns={[
                  { key: "version", label: "Version", render: (r) => `v${r.version}` },
                  { key: "aliases", label: "Alias", render: (r) => (r.aliases as string[]).length
                    ? <div className="flex gap-1">{(r.aliases as string[]).map((a) => <StatusBadge key={a} status={a} label={a} />)}</div> : "—" },
                  { key: "model_type", label: "Model" },
                  { key: "pr_auc", label: "PR-AUC", align: "right", render: (r) => fmt.num((r.metrics as Record<string, number>).pr_auc, 3) },
                  { key: "roc_auc", label: "ROC-AUC", align: "right", render: (r) => fmt.num((r.metrics as Record<string, number>).roc_auc, 3) },
                  { key: "precision", label: "Precision", align: "right", render: (r) => fmt.num((r.metrics as Record<string, number>).precision, 3) },
                  { key: "recall", label: "Recall", align: "right", render: (r) => fmt.num((r.metrics as Record<string, number>).recall, 3) },
                  { key: "f1", label: "F1", align: "right", render: (r) => fmt.num((r.metrics as Record<string, number>).f1, 3) },
                  { key: "brier", label: "Brier", align: "right", render: (r) => fmt.num((r.metrics as Record<string, number>).brier, 3) },
                  { key: "ece", label: "Calib. error", align: "right", render: (r) => fmt.num((r.metrics as Record<string, number>).ece, 3) },
                  { key: "created_at", label: "Registered", render: (r) => fmt.datetime(new Date(Number(r.created_at)).toISOString()) },
                  { key: "promotion", label: "Promotion decision", render: (r) => <span className="text-xs text-text-muted">{(r.promotion as ModelVersion["promotion"]).reason ?? "—"}</span> },
                  { key: "action", label: "", render: (r) => !isAdmin || (r.aliases as string[]).includes("champion") ? null : (
                    <button onClick={() => promote(rm.name, String(r.version))}
                      className="rounded-md border border-brand/50 px-2 py-0.5 text-xs text-brand hover:bg-brand-soft">Promote</button>) },
                ]} />
              </Card>
            ))}
            {d.map((rm) => <CompareVersions key={`cmp-${rm.name}`} model={rm} />)}
          </div>
        )}
      </Async>
    </>
  );
}

export function ModelPerformance() {
  const stats = useApi<Row[]>("/api/v1/predictions/stats?hours=24", 15000);
  const m = useApi<RegisteredModel[]>("/api/v1/models", 60000);
  const perf = useApi<{ latest: Row[] }>("/api/v1/monitoring/drift", 60000);
  const performance = perf.data?.latest.filter((r) => r.kind === "performance") ?? [];
  return (
    <>
      <PageHeader title="Model performance" subtitle="Offline holdout metrics from training, serving statistics from logged predictions, and live precision and recall once real outcomes arrive. Every model here is judged on real records; the source is named with it." />
      <div className="grid gap-4 lg:grid-cols-2">
        <Card title="Holdout metrics by version" subtitle="Time-based holdout: the latest days, never seen in training">
          <Async state={m} isEmpty={(d) => !d.length}>
            {(d) => {
              const rows = d.flatMap((rm) => rm.versions.slice(0, 4).map((v) => ({ label: `${rm.name.split("-")[0]} v${v.version}`, ...v.metrics })));
              return <BarSeriesChart data={rows} x="label" label="Holdout PR-AUC and recall"
                series={[{ key: "pr_auc", label: "PR-AUC", format: (v) => fmt.num(v, 3) }, { key: "recall", label: "Recall", format: (v) => fmt.num(v, 3) }]} />;
            }}
          </Async>
        </Card>
        <Card title="Test results in detail" subtitle="Latest version of each model, on the period after its training data. A model must beat every baseline to be put in service." className="lg:col-span-2">
          <Async state={m} isEmpty={(d) => !d.length} emptyHint="Train one: python -m nexusflow.ml.train_edits, train_cards or train_purchase">
            {(d) => <DataTable rows={d.filter((rm) => rm.versions.length).map((rm) => ({ name: rm.name, champion: rm.aliases.champion, ...rm.versions[0], ...rm.versions[0].metrics })) as Row[]} columns={[
              { key: "name", label: "Model", render: (r) => <span>{String(r.name)} v{String(r.version)}<br /><span className="text-xs text-text-faint">{MODEL_DATA[String(r.name)] ?? ""}</span></span> },
              { key: "champion", label: "In service", render: (r) => String(r.champion) === String(r.version) ? <StatusBadge status="ok" label="yes" /> : <StatusBadge status="info" label={r.champion ? `v${r.champion}` : "no"} /> },
              { key: "pr_auc", label: "PR-AUC", align: "right", render: (r) => <span>{fmt.num(r.pr_auc, 3)}<br /><span className="text-xs text-text-faint">{fmt.num(r.pr_auc_ci_low, 3)}–{fmt.num(r.pr_auc_ci_high, 3)}</span></span> },
              { key: "best_baseline_pr_auc", label: "Best baseline", align: "right", render: (r) => fmt.num(r.best_baseline_pr_auc, 3) },
              { key: "roc_auc", label: "ROC-AUC", align: "right", render: (r) => fmt.num(r.roc_auc, 3) },
              { key: "precision", label: "Precision", align: "right", render: (r) => fmt.pct(r.precision, 1) },
              { key: "recall", label: "Recall", align: "right", render: (r) => fmt.pct(r.recall, 1) },
              { key: "f1", label: "F1", align: "right", render: (r) => fmt.num(r.f1, 3) },
              { key: "false_positive_rate", label: "False pos. rate", align: "right", render: (r) => fmt.pct(r.false_positive_rate, 2) },
              { key: "confusion", label: "TP / FP / FN / TN", align: "right", render: (r) => ["true_positives", "false_positives", "false_negatives", "true_negatives"].map((k) => fmt.int(r[k])).join(" / ") },
              { key: "brier", label: "Brier", align: "right", render: (r) => fmt.num(r.brier, 4) },
              { key: "ece", label: "Calib. error", align: "right", render: (r) => fmt.num(r.ece, 4) },
            ]} />}
          </Async>
        </Card>
        <Card title="Serving, last 24 h">
          <Async state={stats} isEmpty={(d) => !d.length} emptyHint="No predictions logged in the last 24 hours.">
            {(d) => <DataTable rows={d} columns={[
              { key: "model_name", label: "Model" }, { key: "model_version", label: "Version", render: (r) => `v${r.model_version}` },
              { key: "predictions", label: "Predictions", align: "right", render: (r) => fmt.int(r.predictions) },
              { key: "mean_score", label: "Mean score", align: "right", render: (r) => fmt.num(r.mean_score, 3) },
              { key: "positive_decisions", label: "Positive", align: "right", render: (r) => fmt.int(r.positive_decisions) },
              { key: "p50_latency_ms", label: "p50", align: "right", render: (r) => `${fmt.num(r.p50_latency_ms, 0)} ms` },
              { key: "p95_latency_ms", label: "p95", align: "right", render: (r) => `${fmt.num(r.p95_latency_ms, 0)} ms` },
            ]} />}
          </Async>
        </Card>
        <Card title="Live performance" subtitle="Logged live predictions joined with the outcomes that have since become final" className="lg:col-span-2">
          {performance.length ? <DataTable rows={performance} columns={[
            { key: "model_name", label: "Model" }, { key: "model_version", label: "Version", render: (r) => `v${r.model_version}` },
            { key: "status", label: "Status", render: (r) => <StatusBadge status={String(r.status)} /> },
            { key: "precision", label: "Precision", align: "right", render: (r) => fmt.num((r.summary as Row).precision, 3) },
            { key: "recall", label: "Recall", align: "right", render: (r) => fmt.num((r.summary as Row).recall, 3) },
            { key: "pr_auc", label: "PR-AUC", align: "right", render: (r) => fmt.num((r.summary as Row).pr_auc, 3) },
            { key: "labelled", label: "Labelled", align: "right", render: (r) => fmt.int((r.summary as Row).labelled) },
            { key: "created_at", label: "Computed", render: (r) => fmt.datetime(r.created_at) },
          ]} /> : <div className="py-4 text-sm text-text-muted">Not measured yet: it needs 500 live predictions whose outcome is final, and an edit's outcome is final after 48 hours.</div>}
        </Card>
      </div>
    </>
  );
}

interface DriftData { latest: Row[]; history: Row[]; thresholds: { psi_warn: number; psi_alert: number } }

export function Drift() {
  const d = useApi<DriftData>("/api/v1/monitoring/drift", 60000);
  const canOperate = can(useAuth().session, "operate");
  const [running, setRunning] = useState(false);
  const [err, setErr] = useState<string>();
  const run = async () => {
    setRunning(true);
    setErr(undefined);
    try {
      await api.post("/api/v1/monitoring/drift/run");
      d.reload();
    } catch (e) {
      setErr((e as ApiError).message);
    } finally {
      setRunning(false);
    }
  };
  return (
    <>
      <PageHeader title="Drift" subtitle="PSI per feature against the champion's training reference (plus a KS test for numeric features), and PSI of the prediction distribution. Data drift, prediction drift and performance are reported separately.">
        {canOperate && <button onClick={run} disabled={running} className="inline-flex items-center gap-1 rounded-md bg-brand-strong px-3 py-1 text-sm font-medium text-black hover:bg-brand disabled:opacity-60">
          <Play size={14} aria-hidden /> {running ? "Running…" : "Run drift check"}
        </button>}
      </PageHeader>
      {err && <ErrorState message={err} />}
      <Async state={d} isEmpty={(x) => !x.latest.length} emptyHint="Run a drift check (needs registered champion models).">
        {(x) => (
          <div className="space-y-4">
            <div className="text-xs text-text-faint">PSI ≥ {x.thresholds.psi_warn}: warning · ≥ {x.thresholds.psi_alert}: alert</div>
            {x.latest.filter((r) => r.kind === "data").map((r) => {
              const feats = (r.details as Row[]).slice(0, 15);
              return (
                <Card key={String(r.id)} title={`${r.model_name} v${r.model_version} · data drift`}
                  subtitle={`${fmt.int(r.sample_rows)} rows from ${String(r.sample_source).replace("_", " ")} · ${fmt.datetime(r.created_at)}`}
                  action={<StatusBadge status={String(r.status)} />}>
                  <div className="grid gap-4 lg:grid-cols-2">
                    <BarSeriesChart horizontal height={Math.max(200, feats.length * 26)} data={feats} x="feature" label="PSI per feature"
                      categoryWidth={150}
                      colorFor={(row) => (row.status === "alert" ? FRAUD_RED : row.status === "warn" ? "#c98500"
                        : row.status === "info" ? "#6b756f" : SERIES[0])}
                      series={[{ key: "psi", label: "PSI", format: (v) => fmt.num(v, 3) }]} />
                    <DataTable rows={feats} columns={[
                      { key: "feature", label: "Feature" },
                      { key: "psi", label: "PSI", align: "right", render: (f) => fmt.num(f.psi, 3) },
                      { key: "ks_pvalue", label: "KS p-value", align: "right", render: (f) => f.ks_pvalue === null ? "—" : Number(f.ks_pvalue).toExponential(1) },
                      { key: "reference_mean", label: "Train mean", align: "right", render: (f) => fmt.num(f.reference_mean, 2) },
                      { key: "current_mean", label: "Current mean", align: "right", render: (f) => fmt.num(f.current_mean, 2) },
                      { key: "status", label: "Status", render: (f) => <StatusBadge status={String(f.status)} /> },
                    ]} />
                  </div>
                </Card>
              );
            })}
            <Card title="Prediction drift">
              <DataTable rows={x.latest.filter((r) => r.kind === "prediction")} empty="No prediction drift computed yet" columns={[
                { key: "model_name", label: "Model" }, { key: "model_version", label: "Version", render: (r) => `v${r.model_version}` },
                { key: "psi", label: "PSI", align: "right", render: (r) => fmt.num((r.summary as Row).psi, 3) },
                { key: "ref", label: "Train mean score", align: "right", render: (r) => fmt.num((r.summary as Row).reference_mean, 3) },
                { key: "cur", label: "Current mean score", align: "right", render: (r) => fmt.num((r.summary as Row).current_mean, 3) },
                { key: "status", label: "Status", render: (r) => <StatusBadge status={String(r.status)} /> },
              ]} />
            </Card>
            <Card title="History">
              <DataTable rows={x.history} columns={[
                { key: "created_at", label: "When", render: (r) => fmt.datetime(r.created_at) },
                { key: "model_name", label: "Model" }, { key: "kind", label: "Kind" },
                { key: "status", label: "Status", render: (r) => <StatusBadge status={String(r.status)} /> },
                { key: "sample_rows", label: "Rows", align: "right", render: (r) => fmt.int(r.sample_rows) },
              ]} />
            </Card>
          </div>
        )}
      </Async>
    </>
  );
}
