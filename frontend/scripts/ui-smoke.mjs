// Dashboard smoke test through the Chrome DevTools protocol, with no test framework: Node's built-in
// WebSocket and fetch drive a headless Chrome. Every route is opened as a signed-in user; the test fails on
// an uncaught exception, a missing page heading, or a page still loading after the timeout, and with
// --strict also on any error panel (role="alert"). A screenshot of every page is saved.
//
//   UI_SMOKE_TOKEN=<jwt> node scripts/ui-smoke.mjs --base http://127.0.0.1:15173 [--strict] [--out dir]
//
// The token comes from `python -c "from nexusflow.api.security import issue_token; print(issue_token('ui-smoke', 'admin', 15))"`,
// so no password is involved.
import { spawn } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const args = process.argv.slice(2);
const opt = (name, fallback) => {
  const i = args.indexOf(name);
  return i >= 0 ? args[i + 1] : fallback;
};
const BASE = opt("--base", "http://127.0.0.1:15173");
const OUT = opt("--out", "ui-smoke");
const STRICT = args.includes("--strict");
const TIMEOUT_MS = Number(opt("--timeout", "20000"));
const TOKEN = process.env.UI_SMOKE_TOKEN;
if (!TOKEN) throw new Error("set UI_SMOKE_TOKEN (see the header of this file)");

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const SYNTHETIC = args.includes("--synthetic"); // the generator's pages are linked only in synthetic mode
const PAGES = [
  ["/", "Live operations"], ["/edits", "Edit risk"], ["/shopify", "Online shop"], ["/live", "Event stream"],
  ["/overview", "Overview"], ["/revenue", "Revenue"], ["/products", "Products"], ["/customers", "Customers"],
  ["/payments", "Payments"], ["/propensity", "Purchase propensity"], ["/models", "Model registry"],
  ["/models/performance", "Model performance"], ["/drift", "Drift"], ["/pipeline", "Pipeline health"],
  ["/data-quality", "Data quality"], ["/quarantine", "Quarantine"], ["/alerts", "Alerts"],
  ...(SYNTHETIC ? [["/funnel", "Conversion funnel"], ["/fraud", "Fraud monitoring"], ["/fraud/score", "Fraud scoring"]] : []),
];
const MODES = ["LIVE", "BATCH", "SYNTHETIC", "DISCONNECTED"];

/** What a person does, not only what loads: each returns a problem or null. `evaluate` runs code in the page. */
const until = async (evaluate, expression, ms = 10000) => {
  for (const end = Date.now() + ms; Date.now() < end; await sleep(250)) if (await evaluate(expression)) return true;
  return false;
};
const INTERACTIONS = [
  ["the source badge states one mode", "/", async (ev) => {
    await until(ev, `!!document.querySelector('[aria-label="Data source"] [data-mode]')`);
    const mode = await ev(`document.querySelector('[aria-label="Data source"] [data-mode]')?.dataset.mode`);
    return MODES.includes(mode) || mode === "DEGRADED" ? null : `badge is ${mode}`;
  }],
  ["navigation opens a page without reloading", "/", async (ev) => {
    await ev(`window.__kept = true; [...document.querySelectorAll("nav a")].find((a) => a.innerText.includes("Edit risk")).click()`);
    const ok = await until(ev, `document.querySelector("main h1")?.innerText === "Edit risk"`);
    return ok && (await ev("window.__kept === true")) ? null : "Edit risk did not open in place";
  }],
  ["historical pages say they are not live", "/revenue", async (ev) =>
    (await until(ev, `!!document.querySelector('main [data-mode="BATCH"], main [data-mode="SYNTHETIC"]')`)) ? null : "no origin label"],
  ["an unreachable API is shown as DISCONNECTED", "/", async (ev) => {
    await until(ev, `!!document.querySelector('[aria-label="Data source"] [data-mode]')`);
    // Without data no source ever connected, and DISCONNECTED is the truth from the start: nothing can recover.
    const before = await ev(`document.querySelector('[aria-label="Data source"] [data-mode]')?.dataset.mode`);
    if (before === "DISCONNECTED") return STRICT ? "the source is DISCONNECTED to begin with" : null;
    await ev(`window.__fetch = window.fetch; window.fetch = () => Promise.reject(new TypeError("offline"))`);
    const ok = await until(ev, `document.querySelector('[aria-label="Data source"] [data-mode]')?.dataset.mode === "DISCONNECTED"`, 15000);
    await ev("window.fetch = window.__fetch");
    const back = ok && await until(ev, `document.querySelector('[aria-label="Data source"] [data-mode]')?.dataset.mode !== "DISCONNECTED"`, 15000);
    return !ok ? "badge kept its old state" : back ? null : "badge did not recover";
  }],
];

function findChrome() {
  const candidates = [
    process.env.CHROME_PATH,
    "C:/Program Files/Google/Chrome/Application/chrome.exe",
    "C:/Program Files (x86)/Microsoft/Edge/Application/msedge.exe",
    "/usr/bin/google-chrome", "/usr/bin/google-chrome-stable", "/usr/bin/chromium", "/usr/bin/chromium-browser",
  ];
  const found = candidates.find((p) => p && existsSync(p));
  if (!found) throw new Error("no Chrome/Chromium found; set CHROME_PATH");
  return found;
}


async function launch() {
  const port = 9300 + Math.floor(Math.random() * 400);
  const profile = mkdtempSync(join(tmpdir(), "nexusflow-ui-"));
  const chrome = spawn(findChrome(), [
    "--headless=new", `--remote-debugging-port=${port}`, `--user-data-dir=${profile}`, "--no-first-run",
    "--no-default-browser-check", "--disable-gpu", "--window-size=1440,1000", "about:blank",
    ...(process.platform === "linux" ? ["--no-sandbox"] : []),
  ], { stdio: ["ignore", "ignore", "pipe"] });
  let said = "";
  chrome.stderr.on("data", (d) => { said = (said + d).slice(-2000); });
  for (const end = Date.now() + 60000; Date.now() < end && chrome.exitCode === null;) { // a busy CI runner needs more than 10 s
    try {
      const targets = await (await fetch(`http://127.0.0.1:${port}/json/list`)).json();
      const page = targets.find((t) => t.type === "page");
      if (page) return { chrome, ws: page.webSocketDebuggerUrl };
    } catch { /* not up yet */ }
    await sleep(200);
  }
  chrome.kill();
  throw new Error(`Chrome did not open its DevTools port (exit code ${chrome.exitCode}): ${said}`);
}

function connect(url) {
  const ws = new WebSocket(url);
  let id = 0;
  const pending = new Map();
  const listeners = [];
  ws.onmessage = (ev) => {
    const msg = JSON.parse(ev.data);
    if (msg.id && pending.has(msg.id)) {
      const { resolve, reject } = pending.get(msg.id);
      pending.delete(msg.id);
      msg.error ? reject(new Error(msg.error.message)) : resolve(msg.result);
    } else if (msg.method) {
      for (const l of listeners) l(msg);
    }
  };
  const send = (method, params = {}) => new Promise((resolve, reject) => {
    const mid = ++id;
    pending.set(mid, { resolve, reject });
    ws.send(JSON.stringify({ id: mid, method, params }));
  });
  return new Promise((resolve, reject) => {
    ws.onopen = () => resolve({ send, on: (fn) => listeners.push(fn), close: () => ws.close() });
    ws.onerror = reject;
  });
}

const PROBE = `(() => {
  const h1 = document.querySelector("main h1, h1");
  const alerts = [...document.querySelectorAll('[role="alert"]')].map((e) => e.innerText.trim().slice(0, 160));
  const loading = [...document.querySelectorAll('[role="status"]')].some((e) => /Loading/.test(e.innerText) || e.querySelector(".animate-spin") !== null)
    || [...document.querySelectorAll("main div")].some((e) => e.textContent.trim() === "loading");
  const empty = document.body.innerText.includes("No data yet") || document.body.innerText.includes("Nothing to show");
  const surfaces = [...document.querySelectorAll(".recharts-surface")];
  const charts = surfaces.length;
  // a chart with axes but no line, area or bar looks finished to a DOM check and blank to a person
  const blank = [...document.querySelectorAll(".recharts-wrapper")].filter((w) =>
    !w.querySelector(".recharts-line-curve, .recharts-area-curve, .recharts-bar-rectangle, .recharts-dot")).length
    + [...document.querySelectorAll(".recharts-responsive-container")].filter((c) => !c.querySelector(".recharts-wrapper")).length;
  const rows = document.querySelectorAll("tbody tr").length;
  return JSON.stringify({ h1: h1 ? h1.innerText.trim() : null, alerts, loading, empty, charts, blank, rows, url: location.pathname });
})()`;

async function main() {
  mkdirSync(OUT, { recursive: true });
  const { chrome, ws } = await launch();
  const cdp = await connect(ws);
  const exceptions = [];
  cdp.on((m) => {
    if (m.method === "Runtime.exceptionThrown") exceptions.push(m.params.exceptionDetails.exception?.description ?? m.params.exceptionDetails.text);
  });
  await cdp.send("Page.enable");
  await cdp.send("Runtime.enable");
  const session = JSON.stringify({ token: TOKEN, username: "ui-smoke", role: "admin", expiresAt: Date.now() + 15 * 60 * 1000 });
  await cdp.send("Page.addScriptToEvaluateOnNewDocument", {
    source: `try { sessionStorage.setItem("nexusflow.session", ${JSON.stringify(session)}); } catch (e) {}`,
  });

  const results = [];
  for (const [path, title] of PAGES) {
    exceptions.length = 0;
    const started = Date.now();
    await cdp.send("Page.navigate", { url: BASE + path });
    let probe;
    do {
      await sleep(500);
      const r = await cdp.send("Runtime.evaluate", { expression: PROBE, returnByValue: true });
      probe = JSON.parse(r.result.value);
    } while ((probe.loading || probe.blank || probe.h1 === null) && Date.now() - started < TIMEOUT_MS);
    await sleep(800); // let charts finish their first layout
    const { cssContentSize: size } = await cdp.send("Page.getLayoutMetrics");
    // Grow the window to the page instead of using captureBeyondViewport, which sometimes leaves the charts blank.
    const metrics = { width: Math.ceil(size.width), height: Math.min(Math.ceil(size.height), 8000) };
    await cdp.send("Emulation.setDeviceMetricsOverride", { ...metrics, deviceScaleFactor: 1, mobile: false });
    await sleep(700);
    const shot = await cdp.send("Page.captureScreenshot", { format: "png" });
    await cdp.send("Emulation.clearDeviceMetricsOverride");
    const file = join(OUT, `${path === "/" ? "home" : path.slice(1).replaceAll("/", "-")}.png`);
    writeFileSync(file, Buffer.from(shot.data, "base64"));
    const problems = [];
    if (probe.h1 !== title) problems.push(`heading is ${JSON.stringify(probe.h1)}, expected ${JSON.stringify(title)}`);
    if (probe.loading) problems.push(`still loading after ${TIMEOUT_MS} ms`);
    if (probe.blank) problems.push(`${probe.blank} chart(s) drew nothing`);
    if (exceptions.length) problems.push(`uncaught: ${exceptions.join(" | ").slice(0, 300)}`);
    if (STRICT && probe.alerts.length) problems.push(`error panel: ${probe.alerts.join(" | ")}`);
    results.push({ path, ok: problems.length === 0, ms: Date.now() - started, charts: probe.charts, rows: probe.rows,
      alerts: probe.alerts.length, problems });
    console.log(`${problems.length ? "FAIL" : "ok  "} ${path.padEnd(20)} ${String(Date.now() - started).padStart(5)} ms  charts ${probe.charts}  rows ${probe.rows}  alerts ${probe.alerts.length}${problems.length ? "  " + problems.join("; ") : ""}`);
  }
  const evaluate = async (expression) => (await cdp.send("Runtime.evaluate", { expression, returnByValue: true, awaitPromise: true })).result.value;
  for (const [name, path, act] of INTERACTIONS) {
    const started = Date.now();
    await cdp.send("Page.navigate", { url: BASE + path });
    await until(evaluate, `!!document.querySelector("main h1")`);
    let problem;
    try { problem = await act(evaluate); } catch (e) { problem = String(e); }
    results.push({ path, interaction: name, ok: !problem, ms: Date.now() - started, problems: problem ? [problem] : [] });
    console.log(`${problem ? "FAIL" : "ok  "} interaction: ${name}${problem ? `  ${problem}` : ""}`);
  }
  cdp.close();
  chrome.kill();
  writeFileSync(join(OUT, "results.json"), JSON.stringify({ base: BASE, strict: STRICT, results }, null, 2));
  const failed = results.filter((r) => !r.ok).length;
  console.log(`${results.length - failed}/${results.length} checks passed${STRICT ? " (strict)" : ""}; screenshots in ${OUT}`);
  process.exit(failed ? 1 : 0);
}

main().catch((e) => {
  console.error(e);
  process.exit(2);
});
