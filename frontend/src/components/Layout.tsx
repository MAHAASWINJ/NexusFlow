import { useState, type ReactNode } from "react";
import { NavLink } from "react-router-dom";
import {
  Activity, AlertTriangle, LogOut, BadgeDollarSign, Boxes, Brain, CreditCard, Database, FileWarning, Filter, Gauge, LayoutDashboard,
  Menu, Radio, ShieldAlert, ShieldCheck, Store, Target, TrendingUp, Users, Workflow, X,
} from "lucide-react";
import { useApi } from "../lib/api";
import { useAuth } from "../lib/auth";
import { SourceBar, useSources } from "./source";

type NavItem = { to: string; label: string; icon: typeof Activity; synthetic?: boolean };
/** `synthetic` pages belong to the test generator and are listed only while it is the data source. */
export const NAV: { group: string; items: NavItem[] }[] = [
  { group: "Live", items: [
    { to: "/", label: "Live operations", icon: Radio },
    { to: "/edits", label: "Edit risk", icon: ShieldAlert },
    { to: "/shopify", label: "Shopify store", icon: Store },
    { to: "/live", label: "Event stream", icon: Activity },
  ] },
  { group: "Historical retail (batch)", items: [
    { to: "/overview", label: "Overview", icon: LayoutDashboard },
    { to: "/revenue", label: "Revenue", icon: BadgeDollarSign },
    { to: "/funnel", label: "Conversion funnel", icon: Filter, synthetic: true },
    { to: "/products", label: "Products", icon: Boxes },
    { to: "/customers", label: "Customers", icon: Users },
    { to: "/payments", label: "Payments", icon: CreditCard },
    { to: "/propensity", label: "Purchase propensity", icon: Target },
  ] },
  { group: "Models", items: [
    { to: "/models", label: "Model registry", icon: Brain },
    { to: "/models/performance", label: "Model performance", icon: TrendingUp },
    { to: "/drift", label: "Drift", icon: Gauge },
    { to: "/fraud", label: "Fraud monitoring", icon: ShieldAlert, synthetic: true },
    { to: "/fraud/score", label: "Fraud scoring", icon: ShieldCheck, synthetic: true },
  ] },
  { group: "Platform", items: [
    { to: "/pipeline", label: "Pipeline health", icon: Workflow },
    { to: "/data-quality", label: "Data quality", icon: Database },
    { to: "/quarantine", label: "Quarantine", icon: FileWarning },
    { to: "/alerts", label: "Alerts", icon: AlertTriangle },
  ] },
];

function AlertCount() {
  const { data } = useApi<unknown[]>("/api/v1/monitoring/alerts?limit=200", 30000);
  if (!data?.length) return null;
  return <span className="ml-auto rounded-full bg-danger-soft px-1.5 text-xs text-danger" aria-label={`${data.length} open alerts`}>{data.length}</span>;
}

export default function Layout({ children }: { children: ReactNode }) {
  const [open, setOpen] = useState(false);
  const synthetic = useSources().data?.mode === "synthetic";
  const nav = (
    <nav className="flex flex-col gap-5 px-3 py-4" aria-label="Main">
      {NAV.map((g) => (
        <div key={g.group}>
          <div className="px-2 pb-1 text-[11px] font-semibold uppercase tracking-wider text-text-faint">{g.group}</div>
          {g.items.filter((i) => synthetic || !i.synthetic).map(({ to, label, icon: Icon }) => (
            <NavLink key={to} to={to} end onClick={() => setOpen(false)}
              className={({ isActive }) => `flex items-center gap-2 rounded-md px-2 py-1.5 text-sm ${isActive
                ? "bg-brand-soft text-brand" : "text-text-muted hover:bg-ink-2 hover:text-text"}`}>
              <Icon size={16} aria-hidden /> {label}
              {to === "/alerts" && <AlertCount />}
            </NavLink>
          ))}
        </div>
      ))}
    </nav>
  );
  return (
    <div className="flex min-h-screen">
      <aside className="sticky top-0 hidden h-screen w-60 shrink-0 overflow-y-auto border-r border-ink-line bg-ink-1 lg:block">
        <Brand />
        {nav}
        <UserBox />
      </aside>
      {open && (
        <div className="fixed inset-0 z-40 bg-black/70 lg:hidden" onClick={() => setOpen(false)}>
          <aside className="h-full w-64 overflow-y-auto bg-ink-1" onClick={(e) => e.stopPropagation()}>
            <Brand onClose={() => setOpen(false)} />
            {nav}
          </aside>
        </div>
      )}
      <div className="min-w-0 flex-1">
        <div className="flex items-center gap-2 border-b border-ink-line px-4 py-3 lg:hidden">
          <button onClick={() => setOpen(true)} aria-label="Open navigation"><Menu size={20} /></button>
          <span className="font-semibold">NexusFlow</span>
        </div>
        <SourceBar />
        <main className="mx-auto max-w-7xl px-4 py-6 lg:px-8">{children}</main>
      </div>
    </div>
  );
}

function UserBox() {
  const { session, logout } = useAuth();
  if (!session) return null;
  return (
    <div className="flex items-center gap-2 border-t border-ink-line px-5 py-3 text-xs">
      <div className="min-w-0">
        <div className="truncate text-text">{session.username}</div>
        <div className="text-text-faint">{session.role}</div>
      </div>
      <button onClick={logout} className="ml-auto inline-flex items-center gap-1 rounded-md border border-ink-line px-2 py-1 hover:bg-ink-3">
        <LogOut size={12} aria-hidden /> Sign out
      </button>
    </div>
  );
}

function Brand({ onClose }: { onClose?: () => void }) {
  return (
    <div className="flex items-center gap-2 border-b border-ink-line px-5 py-4">
      <svg width="22" height="22" viewBox="0 0 32 32" aria-hidden>
        <path d="M8 22V10l8 8 8-8v12" stroke="#22c55e" strokeWidth="3" fill="none" strokeLinecap="round" strokeLinejoin="round" />
      </svg>
      <div>
        <div className="font-semibold leading-tight">NexusFlow</div>
        <div className="text-[11px] text-text-faint">Real-time data &amp; ML platform</div>
      </div>
      {onClose && <button className="ml-auto" onClick={onClose} aria-label="Close navigation"><X size={18} /></button>}
    </div>
  );
}
