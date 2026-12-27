import { useEffect, useRef, useState } from "react";
import { token } from "./auth";

export interface LiveEvent {
  event_id: string;
  event_type: string;
  event_timestamp: string;
  customer_id: string;
  product_id: string | null;
  order_id: string | null;
  amount_usd: number | null;
  country: string | null;
  device_type: string | null;
  payment_method: string | null;
  topic: string;
}

export interface FraudFlag {
  order_id: string;
  customer_id: string;
  amount_usd: number;
  score: number;
  reasons: string[];
  at: string;
}

export interface LiveSnapshot {
  connected: boolean;
  last_error: string | null;
  records_per_second_1m: number;
  live_records_per_second_1m: number;
  live_delay_s: { p50: number | null; p95: number | null; events: number };
  recent_risky_edits: { edit_id: string; title: string; user_kind: string; score: number; delta: number; at: string; model_version: string }[];
  scoring_error: string | null;
  throughput: { t: number; records: number; live: number }[];
  minutes: ({ minute: string } & Record<string, number | string>)[];
  recent_events: LiveEvent[];
  recent_fraud_flags: FraudFlag[];
  totals: Record<string, number>;
  since: string;
  time_basis: string;
}

export type LiveStatus = "connecting" | "open" | "closed";

/** Subscribes to /ws/live with automatic reconnection (exponential back-off up to 15 s). */
export function useLive() {
  const [snapshot, setSnapshot] = useState<LiveSnapshot>();
  const [status, setStatus] = useState<LiveStatus>("connecting");
  const [lastMessage, setLastMessage] = useState<number>();
  const retry = useRef(1000);

  useEffect(() => {
    let ws: WebSocket | undefined;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let stopped = false;

    const connect = () => {
      setStatus("connecting");
      const proto = location.protocol === "https:" ? "wss" : "ws";
      // Browsers cannot send headers on WebSockets, so the token travels as a query parameter.
      ws = new WebSocket(`${proto}://${location.host}/ws/live?token=${encodeURIComponent(token() ?? "")}`);
      ws.onopen = () => {
        setStatus("open");
        retry.current = 1000;
      };
      ws.onmessage = (msg) => {
        const payload = JSON.parse(msg.data);
        if (payload.type === "snapshot") {
          setSnapshot(payload.data);
          setLastMessage(Date.now());
        }
      };
      ws.onclose = () => {
        setStatus("closed");
        if (!stopped) {
          timer = setTimeout(connect, retry.current);
          retry.current = Math.min(retry.current * 2, 15000);
        }
      };
      ws.onerror = () => ws?.close();
    };
    connect();
    return () => {
      stopped = true;
      if (timer) clearTimeout(timer);
      ws?.close();
    };
  }, []);

  return { snapshot, status, lastMessage };
}
