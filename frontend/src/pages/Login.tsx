import { useState, type FormEvent } from "react";
import { LockKeyhole } from "lucide-react";
import type { Session } from "../lib/auth";

export default function Login({ onLogin, notice }: { onLogin: (s: Session) => void; notice?: string }) {
  const [username, setUsername] = useState("");
  const [password, setPassword] = useState("");
  const [error, setError] = useState<string>();
  const [busy, setBusy] = useState(false);

  const submit = async (e: FormEvent) => {
    e.preventDefault();
    setBusy(true);
    setError(undefined);
    try {
      const res = await fetch("/api/v1/auth/login", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ username, password }),
      });
      const body = await res.json().catch(() => ({}));
      if (!res.ok) {
        setError(res.status === 429 ? "Too many attempts. Wait a minute and try again." : body.detail ?? "Sign-in failed");
        return;
      }
      onLogin({ token: body.access_token, username: body.username, role: body.role,
        expiresAt: Date.now() + body.expires_in * 1000 });
    } catch {
      setError("Cannot reach the NexusFlow API. Is it running?");
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="flex min-h-screen items-center justify-center px-4">
      <form onSubmit={submit} className="w-full max-w-sm rounded-xl border border-ink-line bg-ink-1 p-6" aria-labelledby="login-title">
        <div className="mb-5 flex items-center gap-2">
          <svg width="26" height="26" viewBox="0 0 32 32" aria-hidden>
            <path d="M8 22V10l8 8 8-8v12" stroke="#22c55e" strokeWidth="3" fill="none" strokeLinecap="round" strokeLinejoin="round" />
          </svg>
          <div>
            <h1 id="login-title" className="text-lg font-semibold">NexusFlow</h1>
            <p className="text-xs text-text-faint">Sign in to the platform dashboard</p>
          </div>
        </div>
        {notice && <div className="mb-3 rounded-md border border-warn/40 bg-warn-soft px-3 py-2 text-xs text-warn">{notice}</div>}
        <label className="mb-3 flex flex-col gap-1 text-xs text-text-muted">
          Username
          <input value={username} onChange={(e) => setUsername(e.target.value)} autoComplete="username" required autoFocus
            className="rounded-md border border-ink-line bg-ink-2 px-3 py-2 text-sm text-text" />
        </label>
        <label className="mb-4 flex flex-col gap-1 text-xs text-text-muted">
          Password
          <input type="password" value={password} onChange={(e) => setPassword(e.target.value)} autoComplete="current-password" required
            className="rounded-md border border-ink-line bg-ink-2 px-3 py-2 text-sm text-text" />
        </label>
        {error && <div className="mb-3 text-sm text-danger" role="alert">{error}</div>}
        <button disabled={busy} className="inline-flex w-full items-center justify-center gap-2 rounded-md bg-brand-strong px-4 py-2 text-sm font-medium text-black hover:bg-brand disabled:opacity-60">
          <LockKeyhole size={14} aria-hidden /> {busy ? "Signing in…" : "Sign in"}
        </button>
      </form>
    </div>
  );
}
