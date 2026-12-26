import { X } from "lucide-react";
import { useApi } from "../lib/api";
import { fmt } from "../lib/format";
import { Async, Card, DataTable, StatusBadge } from "./ui";

type Row = Record<string, unknown>;

interface DayOrdersData {
  day: string;
  summary: { orders: number; paid: number; paid_usd: number; fraud: number };
  orders: Row[];
  truncated: boolean;
}

/** The orders behind one day of a daily chart (marts.fct_orders), opened by clicking the chart or table. */
export function DayOrders({ day, fraudOnly = false, onClose }: { day: string; fraudOnly?: boolean; onClose: () => void }) {
  const d = useApi<DayOrdersData>(`/api/v1/analytics/orders?day=${day}&limit=200${fraudOnly ? "&fraud_only=true" : ""}`);
  const title = `${fraudOnly ? "Confirmed fraud orders" : "Orders"} on ${fmt.date(day)}`;
  return (
    <Card title={title} className="lg:col-span-2"
      subtitle={d.data ? `${fmt.int(d.data.summary.orders)} orders · ${fmt.int(d.data.summary.paid)} paid · ${fmt.usd(d.data.summary.paid_usd)} · ${fmt.int(d.data.summary.fraud)} confirmed fraud${d.data.truncated ? " · newest 200 shown" : ""}` : undefined}
      action={<button type="button" onClick={onClose} aria-label="Close drill-down"
        className="rounded-md p-1 text-text-muted hover:bg-ink-2 hover:text-text"><X size={16} aria-hidden /></button>}>
      <Async state={d} isEmpty={(x) => !x.orders.length} emptyHint="No orders on this day.">
        {(x) => <DataTable rows={x.orders} max={200} columns={[
          { key: "order_id", label: "Order" },
          { key: "customer_id", label: "Customer" },
          { key: "created_ts", label: "Created", render: (r) => fmt.datetime(r.created_ts) },
          { key: "status", label: "Status", render: (r) => <StatusBadge status={r.status === "paid" ? "ok" : r.status === "failed" ? "fail" : "info"} label={String(r.status)} /> },
          { key: "order_amount_usd", label: "Amount", align: "right", render: (r) => fmt.usd(r.order_amount_usd, true) },
          { key: "payment_method", label: "Method" },
          { key: "failed_attempts", label: "Failed tries", align: "right", render: (r) => fmt.int(r.failed_attempts) },
          { key: "country", label: "Country" },
          { key: "is_fraud", label: "Label", render: (r) => !r.is_labelled ? <span className="text-text-faint">pending</span>
            : <StatusBadge status={r.is_fraud ? "fraud" : "ok"} label={r.is_fraud ? "fraud" : "legit"} /> },
        ]} />}
      </Async>
    </Card>
  );
}
