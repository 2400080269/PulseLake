import { useCallback, useEffect, useState } from "react";
import { CopilotView } from "./components/CopilotView";
import { LiveAnalyticsView } from "./components/LiveAnalyticsView";
import { QuarantineView } from "./components/QuarantineView";
import { SidebarRail } from "./components/SidebarRail";
import { TopStatusBar } from "./components/TopStatusBar";
import {
  fetchCategories,
  fetchHealth,
  fetchOverview,
  fetchQuarantine,
  resolveApiBaseUrl,
} from "./lib/api";
import type {
  ApiStatus,
  CategoriesResponse,
  DashboardView,
  HealthResponse,
  OverviewMetricsResponse,
  QuarantineResponse,
} from "./types/api";

export default function App() {
  const [apiBase, setApiBase] = useState<string>(() => resolveApiBaseUrl());
  const [activeView, setActiveView] = useState<DashboardView>("analytics");
  const [lookbackMinutes, setLookbackMinutes] = useState<number>(15);
  const [autoRefresh, setAutoRefresh] = useState<boolean>(true);
  const [mobileNavOpen, setMobileNavOpen] = useState<boolean>(false);

  const [apiStatus, setApiStatus] = useState<ApiStatus>("waking");
  const [isRefreshing, setIsRefreshing] = useState<boolean>(true);
  const [lastSynced, setLastSynced] = useState<Date | null>(null);

  const [health, setHealth] = useState<HealthResponse | null>(null);
  const [overview, setOverview] = useState<OverviewMetricsResponse | null>(null);
  const [categories, setCategories] = useState<CategoriesResponse | null>(null);
  const [quarantine, setQuarantine] = useState<QuarantineResponse | null>(null);

  const syncAll = useCallback(async () => {
    setIsRefreshing(true);
    try {
      const [hRes, ovRes, catRes, qRes] = await Promise.all([
        fetchHealth(apiBase),
        fetchOverview(apiBase, lookbackMinutes),
        fetchCategories(apiBase, lookbackMinutes),
        fetchQuarantine(apiBase, 100),
      ]);

      if (hRes.data) setHealth(hRes.data);
      if (ovRes.data) setOverview(ovRes.data);
      if (catRes.data) setCategories(catRes.data);
      if (qRes.data) setQuarantine(qRes.data);

      if (hRes.status === "ok" || ovRes.status === "ok") {
        setApiStatus("ok");
        setLastSynced(new Date());
      } else if (hRes.status === "waking" || ovRes.status === "waking") {
        setApiStatus("waking");
      } else {
        setApiStatus("offline");
      }
    } finally {
      setIsRefreshing(false);
    }
  }, [apiBase, lookbackMinutes]);

  useEffect(() => {
    void syncAll();
  }, [syncAll]);

  useEffect(() => {
    if (!autoRefresh && apiStatus !== "waking") {
      return;
    }
    const intervalMs = apiStatus === "waking" ? 4000 : 5000;
    const timer = window.setInterval(() => {
      void syncAll();
    }, intervalMs);
    return () => window.clearInterval(timer);
  }, [autoRefresh, apiStatus, syncAll]);

  const quarantinedCount = overview?.quarantined_records ?? quarantine?.total_quarantined ?? 0;

  return (
    <div className="flex min-h-screen bg-[#090D16] text-slate-50">
      <a href="#main-content" className="skip-link">
        Skip to main content
      </a>

      <SidebarRail
        activeView={activeView}
        onSelectView={setActiveView}
        quarantinedCount={quarantinedCount}
        health={health}
        apiStatus={apiStatus}
        apiBase={apiBase}
        onUpdateApiBase={setApiBase}
        mobileOpen={mobileNavOpen}
        onCloseMobile={() => setMobileNavOpen(false)}
      />

      <div className="flex min-w-0 flex-1 flex-col">
        <TopStatusBar
          activeView={activeView}
          health={health}
          apiStatus={apiStatus}
          lastSynced={lastSynced}
          autoRefresh={autoRefresh}
          onToggleAutoRefresh={() => setAutoRefresh((prev) => !prev)}
          lookbackMinutes={lookbackMinutes}
          onChangeLookback={setLookbackMinutes}
          isRefreshing={isRefreshing}
          onManualRefresh={() => void syncAll()}
          onOpenMobileNav={() => setMobileNavOpen(true)}
        />

        <main id="main-content" tabIndex={-1} className="flex-1 px-4 py-6 sm:px-6">
          <div className="mx-auto max-w-7xl">
            {activeView === "analytics" && (
              <LiveAnalyticsView
                overview={overview}
                categoriesData={categories}
                isLoading={isRefreshing}
              />
            )}
            {activeView === "quarantine" && (
              <QuarantineView quarantine={quarantine} isLoading={isRefreshing} />
            )}
            {activeView === "copilot" && <CopilotView apiBase={apiBase} />}
          </div>
        </main>
      </div>
    </div>
  );
}
