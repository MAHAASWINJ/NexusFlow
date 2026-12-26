const usd0 = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD", maximumFractionDigits: 0 });
const usd2 = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD", maximumFractionDigits: 2 });
const int = new Intl.NumberFormat("en-US");
const compact = new Intl.NumberFormat("en-US", { notation: "compact", maximumFractionDigits: 1 });

const isNum = (v: unknown): v is number => typeof v === "number" && Number.isFinite(v);

export const fmt = {
  usd: (v: unknown, cents = false) => (isNum(v) ? (cents ? usd2 : usd0).format(v) : "—"),
  int: (v: unknown) => (isNum(v) ? int.format(Math.round(v)) : "—"),
  compact: (v: unknown) => (isNum(v) ? compact.format(v) : "—"),
  pct: (v: unknown, digits = 1) => (isNum(v) ? `${(v * 100).toFixed(digits)}%` : "—"),
  num: (v: unknown, digits = 2) => (isNum(v) ? v.toFixed(digits) : "—"),
  date: (v: unknown) => (v ? new Date(String(v)).toLocaleDateString("en-GB", { day: "2-digit", month: "short", timeZone: "UTC" }) : "—"),
  datetime: (v: unknown) =>
    v
      ? new Date(String(v)).toLocaleString("en-GB", {
          day: "2-digit", month: "short", hour: "2-digit", minute: "2-digit", second: "2-digit", timeZone: "UTC",
        }) + " UTC"
      : "—",
  time: (v: unknown) =>
    v ? new Date(String(v)).toLocaleTimeString("en-GB", { hour: "2-digit", minute: "2-digit", timeZone: "UTC" }) : "—",
  ago: (ms: number | undefined) => {
    if (!ms) return "never";
    const s = Math.round((Date.now() - ms) / 1000);
    return s < 60 ? `${s}s ago` : `${Math.round(s / 60)}m ago`;
  },
};

/** Percentage change from `prev` to `cur`, or undefined when not computable. */
export function delta(cur: unknown, prev: unknown): number | undefined {
  return isNum(cur) && isNum(prev) && prev !== 0 ? (cur - prev) / prev : undefined;
}
