import { lazy, Suspense } from "react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { BrowserRouter, Navigate, Outlet, Route, Routes } from "react-router-dom";
import { AppShell } from "./components/AppShell";
import { ErrorState, LoadingState } from "./components/ui";
import { AuthProvider, useAuth } from "./lib/auth";

const AccessPage = lazy(() => import("./pages/AccessPage").then((page) => ({ default: page.AccessPage })));
const AssetsPage = lazy(() => import("./pages/AssetsPage").then((page) => ({ default: page.AssetsPage })));
const DiscoveryPage = lazy(() => import("./pages/DiscoveryPage").then((page) => ({ default: page.DiscoveryPage })));
const ExecutionsPage = lazy(() => import("./pages/ExecutionsPage").then((page) => ({ default: page.ExecutionsPage })));
const LineagePage = lazy(() => import("./pages/LineagePage").then((page) => ({ default: page.LineagePage })));
const LoginPage = lazy(() => import("./pages/LoginPage").then((page) => ({ default: page.LoginPage })));
const MonitoringPage = lazy(() => import("./pages/MonitoringPage").then((page) => ({ default: page.MonitoringPage })));
const OverviewPage = lazy(() => import("./pages/OverviewPage").then((page) => ({ default: page.OverviewPage })));
const ReconciliationPage = lazy(() => import("./pages/ReconciliationPage").then((page) => ({ default: page.ReconciliationPage })));
const RepairsPage = lazy(() => import("./pages/RepairsPage").then((page) => ({ default: page.RepairsPage })));
const ReviewsPage = lazy(() => import("./pages/ReviewsPage").then((page) => ({ default: page.ReviewsPage })));

const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      retry: 1,
      refetchOnWindowFocus: true,
    },
    mutations: {
      retry: false,
    },
  },
});

function ProtectedApplication() {
  const { session, loading, error, refresh } = useAuth();
  if (loading) return <LoadingState label="Checking authenticated session…" />;
  if (error) return <div className="session-error"><ErrorState error={error} retry={() => void refresh()} /></div>;
  if (!session) return <Navigate to="/login" replace />;
  return <Outlet />;
}

function DashboardRoutes() {
  return (
    <Suspense fallback={<LoadingState label="Loading dashboard page…" />}>
      <Routes>
        <Route path="/login" element={<LoginPage />} />
        <Route element={<ProtectedApplication />}>
          <Route element={<AppShell />}>
            <Route index element={<OverviewPage />} />
            <Route path="assets" element={<AssetsPage />} />
            <Route path="discovery" element={<DiscoveryPage />} />
            <Route path="lineage" element={<LineagePage />} />
            <Route path="executions" element={<ExecutionsPage />} />
            <Route path="reconciliation" element={<ReconciliationPage />} />
            <Route path="monitoring" element={<MonitoringPage />} />
            <Route path="repairs" element={<RepairsPage />} />
            <Route path="reviews" element={<ReviewsPage />} />
            <Route path="access" element={<AccessPage />} />
            <Route path="*" element={<Navigate to="/" replace />} />
          </Route>
        </Route>
      </Routes>
    </Suspense>
  );
}

export default function App() {
  return (
    <QueryClientProvider client={queryClient}>
      <AuthProvider>
        <BrowserRouter>
          <DashboardRoutes />
        </BrowserRouter>
      </AuthProvider>
    </QueryClientProvider>
  );
}
