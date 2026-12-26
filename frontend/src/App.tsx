import { Route, Routes } from "react-router-dom";
import Layout from "./components/Layout";
import { Empty } from "./components/ui";
import { Funnel, Overview, Payments, Products, Revenue } from "./pages/business";
import { CustomerDetail, Customers, Propensity } from "./pages/customers";
import { FraudMonitor, FraudScoring } from "./pages/fraud";
import { Drift, ModelPerformance, Models } from "./pages/ml";
import { Alerts, DataQuality, LiveStream, Pipeline, Quarantine } from "./pages/platform";

export default function App() {
  return (
    <Layout>
      <Routes>
        <Route path="/" element={<Overview />} />
        <Route path="/live" element={<LiveStream />} />
        <Route path="/revenue" element={<Revenue />} />
        <Route path="/funnel" element={<Funnel />} />
        <Route path="/products" element={<Products />} />
        <Route path="/customers" element={<Customers />} />
        <Route path="/customers/:id" element={<CustomerDetail />} />
        <Route path="/payments" element={<Payments />} />
        <Route path="/fraud" element={<FraudMonitor />} />
        <Route path="/fraud/score" element={<FraudScoring />} />
        <Route path="/propensity" element={<Propensity />} />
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
  );
}
