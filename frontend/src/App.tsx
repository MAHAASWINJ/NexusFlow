import { useEffect, useState } from "react";
import { Route, Routes } from "react-router-dom";
import { AuthContext, clearSession, EXPIRED_EVENT, loadSession, saveSession, type Session } from "./lib/auth";
import { api } from "./lib/api";
import Login from "./pages/Login";
import Layout from "./components/Layout";
import { Empty } from "./components/ui";
import { Funnel, Overview, Payments, Products, Revenue } from "./pages/business";
import { CustomerDetail, Customers, Propensity } from "./pages/customers";
import { FraudMonitor, FraudScoring } from "./pages/fraud";
import { Drift, ModelPerformance, Models } from "./pages/ml";
import { EditRisk, LiveOperations } from "./pages/live";
import { Shopify } from "./pages/shopify";
import { BatchNotice } from "./components/source";
import { Alerts, DataQuality, LiveStream, Pipeline, Quarantine } from "./pages/platform";

export default function App() {
  const [session, setSession] = useState<Session | null>(loadSession);
  const [notice, setNotice] = useState<string>();

  useEffect(() => {
    const expired = () => {
      setSession(null);
      setNotice("Your session expired. Please sign in again.");
    };
    window.addEventListener(EXPIRED_EVENT, expired);
    return () => window.removeEventListener(EXPIRED_EVENT, expired);
  }, []);

  // Renew the token while the dashboard is open; the server ends the session after its maximum age.
  useEffect(() => {
    if (!session) return;
    const timer = setTimeout(async () => {
      try {
        const r = await api.post<{ access_token: string; expires_in: number }>("/api/v1/auth/refresh");
        const next = { ...session, token: r.access_token, expiresAt: Date.now() + r.expires_in * 1000 };
        saveSession(next);
        setSession(next);
      } catch {
        /* the current token stays valid until it expires; then the sign-in screen appears */
      }
    }, Math.max((session.expiresAt - Date.now()) * 0.7, 5000));
    return () => clearTimeout(timer);
  }, [session]);

  if (!session) {
    return <Login notice={notice} onLogin={(s) => { saveSession(s); setSession(s); setNotice(undefined); }} />;
  }
  const logout = async () => {
    await api.post("/api/v1/auth/logout").catch(() => undefined); // ends it on the server too, if reachable
    clearSession();
    setSession(null);
  };
  return (
    <AuthContext.Provider value={{ session, logout }}>
    <Layout>
      <Routes>
        <Route path="/" element={<LiveOperations />} />
        <Route path="/edits" element={<EditRisk />} />
        <Route path="/shopify" element={<Shopify />} />
        <Route path="/live" element={<LiveStream />} />
        <Route path="/overview" element={<><BatchNotice /><Overview /></>} />
        <Route path="/revenue" element={<><BatchNotice /><Revenue /></>} />
        <Route path="/funnel" element={<><BatchNotice /><Funnel /></>} />
        <Route path="/products" element={<><BatchNotice /><Products /></>} />
        <Route path="/customers" element={<><BatchNotice /><Customers /></>} />
        <Route path="/customers/:id" element={<><BatchNotice /><CustomerDetail /></>} />
        <Route path="/payments" element={<><BatchNotice /><Payments /></>} />
        <Route path="/fraud" element={<FraudMonitor />} />
        <Route path="/fraud/score" element={<FraudScoring />} />
        <Route path="/propensity" element={<><BatchNotice /><Propensity /></>} />
        <Route path="/models" element={<Models />} />
        <Route path="/models/performance" element={<ModelPerformance />} />
        <Route path="/drift" element={<Drift />} />
        <Route path="/pipeline" element={<Pipeline />} />
        <Route path="/data-quality" element={<DataQuality />} />
        <Route path="/quarantine" element={<Quarantine />} />
        <Route path="/alerts" element={<Alerts />} />
        <Route path="*" element={<Empty title="Page not found" hint="Use the navigation on the left." />} />
      </Routes>
    </Layout>
    </AuthContext.Provider>
  );
}
