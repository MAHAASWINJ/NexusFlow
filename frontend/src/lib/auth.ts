import { createContext, useContext } from "react";

/** The session lives in sessionStorage: it ends with the browser tab, and is never in a cookie. */
export interface Session {
  token: string;
  username: string;
  role: "viewer" | "analyst" | "admin" | "service";
  expiresAt: number; // epoch ms
}

const KEY = "nexusflow.session";
export const EXPIRED_EVENT = "nexusflow:auth-expired";

export function loadSession(): Session | null {
  try {
    const raw = sessionStorage.getItem(KEY);
    if (!raw) return null;
    const s = JSON.parse(raw) as Session;
    return s.expiresAt > Date.now() ? s : null;
  } catch {
    return null;
  }
}

export function saveSession(s: Session): void {
  try {
    sessionStorage.setItem(KEY, JSON.stringify(s));
  } catch {
    /* private mode: the session still works for this page load */
  }
}

export function clearSession(): void {
  try {
    sessionStorage.removeItem(KEY);
  } catch {
    /* ignore */
  }
}

export function token(): string | null {
  return loadSession()?.token ?? null;
}

const PERMS: Record<Session["role"], string[]> = {
  viewer: ["read"],
  analyst: ["read", "predict", "operate"],
  admin: ["read", "predict", "operate", "admin"],
  service: ["read", "predict", "operate"],
};

export function can(session: Session | null, permission: string): boolean {
  return !!session && PERMS[session.role]?.includes(permission);
}

export const AuthContext = createContext<{ session: Session | null; logout: () => void }>({
  session: null,
  logout: () => {},
});

export const useAuth = () => useContext(AuthContext);
