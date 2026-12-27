import { useCallback, useEffect, useRef, useState } from "react";
import { clearSession, EXPIRED_EVENT, token } from "./auth";

export class ApiError extends Error {
  constructor(public status: number, message: string) {
    super(message);
  }
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  let res: Response;
  try {
    const auth: Record<string, string> = token() ? { Authorization: `Bearer ${token()}` } : {};
    res = await fetch(path, { ...init, headers: { "Content-Type": "application/json", ...auth, ...(init?.headers ?? {}) } });
  } catch {
    throw new ApiError(0, "Cannot reach the NexusFlow API. Is it running? (python -m nexusflow.stack up app)");
  }
  if (res.status === 401) {
    // Expired or revoked token: drop the session and send the user back to the sign-in screen.
    clearSession();
    window.dispatchEvent(new Event(EXPIRED_EVENT));
  }
  if (!res.ok) {
    let detail = res.statusText;
    try {
      const body = await res.json();
      detail = typeof body.detail === "string" ? body.detail : JSON.stringify(body.detail ?? body);
    } catch {
      /* keep statusText */
    }
    throw new ApiError(res.status, detail);
  }
  return (res.status === 204 ? undefined : res.json()) as Promise<T>;
}

export const api = {
  get: <T,>(path: string) => request<T>(path),
  post: <T,>(path: string, body?: unknown) =>
    request<T>(path, { method: "POST", body: body === undefined ? undefined : JSON.stringify(body) }),
};

export interface ApiState<T> {
  data: T | undefined;
  error: ApiError | undefined;
  loading: boolean;
  reload: () => void;
  updatedAt: number | undefined;
}

/** Fetch `path`, optionally re-fetching every `refreshMs`. Keeps the last good data while refreshing. */
export function useApi<T>(path: string | null, refreshMs?: number): ApiState<T> {
  const [data, setData] = useState<T>();
  const [error, setError] = useState<ApiError>();
  const [loading, setLoading] = useState(Boolean(path));
  const [updatedAt, setUpdatedAt] = useState<number>();
  const [tick, setTick] = useState(0);
  const alive = useRef(true);

  useEffect(() => {
    alive.current = true;
    return () => {
      alive.current = false;
    };
  }, []);

  useEffect(() => {
    if (!path) return;
    let cancelled = false;
    setLoading(true);
    api
      .get<T>(path)
      .then((d) => {
        if (!cancelled && alive.current) {
          setData(d);
          setError(undefined);
          setUpdatedAt(Date.now());
        }
      })
      .catch((e: ApiError) => !cancelled && alive.current && setError(e))
      .finally(() => !cancelled && alive.current && setLoading(false));
    return () => {
      cancelled = true;
    };
  }, [path, tick]);

  useEffect(() => {
    if (!refreshMs || !path) return;
    const id = setInterval(() => setTick((t) => t + 1), refreshMs);
    return () => clearInterval(id);
  }, [refreshMs, path]);

  const reload = useCallback(() => setTick((t) => t + 1), []);
  return { data, error, loading, reload, updatedAt };
}
