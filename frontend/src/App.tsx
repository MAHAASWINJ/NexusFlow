import { useEffect, useState } from "react";
import { Route, Routes } from "react-router-dom";
import { AuthContext, clearSession, EXPIRED_EVENT, loadSession, saveSession, type Session } from "./lib/auth";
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

  if (!session) {
    return <Login notice={notice} onLogin={(s) => { saveSession(s); setSession(s); setNotice(undefined); }} />;
  }
  const logout = () => {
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
