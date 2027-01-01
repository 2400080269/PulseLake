import { AlertCircle, Clock, Menu, RefreshCw } from "lucide-react";
import type { ApiStatus, DashboardView, HealthResponse } from "../types/api";
import { formatUtcClock } from "../lib/format";

interface TopStatusBarProps {
  activeView: DashboardView;
  health: HealthResponse | null;
  apiStatus: ApiStatus;
  lastSynced: Date | null;
  autoRefresh: boolean;
  onToggleAutoRefresh: () => void;
  lookbackMinutes: number;
  onChangeLookback: (minutes: number) => void;
  isRefreshing: boolean;
  onManualRefresh: () => void;
  onOpenMobileNav: () => void;
}

const VIEW_META: Record<DashboardView, { title: string; subtitle: string }> = {
  analytics: {
    title: "Executive Live Analytics",
    subtitle: "1-minute tumbling windows over Delta Lake Gold metrics",
  },
  quarantine: {
    title: "Data Quality & Quarantine",
    subtitle: "Silver layer DLQ isolation and schema violation telemetry",
  },
  copilot: {
    title: "AI Insights Copilot",
    subtitle: "Natural language to read-only DuckDB SQL intelligence",
  },
};

const LOOKBACK_OPTIONS = [5, 15, 30, 60];

export function TopStatusBar({
  activeView,
  health,
  apiStatus,
  lastSynced,
  autoRefresh,
  onToggleAutoRefresh,
  lookbackMinutes,
  onChangeLookback,
  isRefreshing,
  onManualRefresh,
  onOpenMobileNav,
}: TopStatusBarProps) {
  const meta = VIEW_META[activeView];
  const rawEnv = health?.environment
    ? health.environment.charAt(0).toUpperCase() + health.environment.slice(1)
    : apiStatus === "waking"
      ? "Production"
      : "Disconnected";

  return (
    <header className="border-b border-slate-800/80 bg-[#0B101B]/95 px-4 py-3.5 backdrop-blur-md sm:px-6">
      <div className="mx-auto flex max-w-7xl flex-wrap items-center justify-between gap-3">
        <div className="flex items-center gap-3">
          <button
            type="button"
            onClick={onOpenMobileNav}
            aria-label="Open navigation menu"
            className="rounded-lg border border-slate-800 bg-slate-900 p-2 text-slate-300 hover:bg-slate-800 lg:hidden"
          >
            <Menu className="h-4 w-4" aria-hidden="true" />
          </button>
          <div>
            <h1 className="text-lg font-bold tracking-tight text-slate-50 sm:text-xl">
              {meta.title}
            </h1>
            <p className="text-xs text-slate-400">{meta.subtitle}</p>
          </div>
        </div>

        <div className="flex flex-wrap items-center gap-2">
          {/* Status Badge */}
          <span
            aria-live="polite"
            className={`inline-flex items-center gap-2 rounded-full border px-2.5 py-1 text-xs font-semibold ${
              apiStatus === "ok"
                ? "border-emerald-500/35 bg-emerald-500/15 text-emerald-300"
                : apiStatus === "waking"
                  ? "border-amber-500/35 bg-amber-500/15 text-amber-300"
                  : "border-rose-500/35 bg-rose-500/15 text-rose-300"
            }`}
          >
            <span
              className={`h-2 w-2 rounded-full ${
                apiStatus === "ok"
                  ? "live-pulse-dot bg-emerald-400"
                  : apiStatus === "waking"
                    ? "bg-amber-400"
                    : "bg-rose-400"
              }`}
              aria-hidden="true"
            />
            {apiStatus === "ok" ? "LIVE" : apiStatus === "waking" ? "WAKING UP" : "OFFLINE"}
          </span>

          {/* Environment Pill */}
          <span className="hidden rounded-full border border-sky-500/25 bg-sky-500/10 px-2.5 py-1 text-xs font-medium text-sky-300 sm:inline-flex">
            {rawEnv} • Delta Lake
          </span>

          {/* Lookback Selector */}
          {activeView === "analytics" && (
            <div
              role="group"
              aria-label="Lookback window"
              className="inline-flex items-center rounded-lg border border-slate-800 bg-slate-900/90 p-0.5"
            >
              {LOOKBACK_OPTIONS.map((mins) => (
                <button
                  key={mins}
                  type="button"
                  aria-pressed={lookbackMinutes === mins}
                  onClick={() => onChangeLookback(mins)}
                  className={`font-mono-tabular rounded-md px-2 py-1 text-xs font-medium transition ${
                    lookbackMinutes === mins
                      ? "bg-slate-700 text-slate-50"
                      : "text-slate-400 hover:text-slate-200"
                  }`}
                >
                  {mins}m
                </button>
              ))}
            </div>
          )}

          {/* Auto-refresh toggle */}
          <button
            type="button"
            aria-pressed={autoRefresh}
            onClick={onToggleAutoRefresh}
            className={`inline-flex items-center gap-1.5 rounded-lg border px-2.5 py-1.5 text-xs font-medium transition ${
              autoRefresh
                ? "border-emerald-500/35 bg-emerald-500/10 text-emerald-300"
                : "border-slate-700 bg-slate-900 text-slate-400 hover:text-slate-200"
            }`}
          >
            <span
              className={`h-1.5 w-1.5 rounded-full ${
                autoRefresh ? "bg-emerald-400" : "bg-slate-500"
              }`}
              aria-hidden="true"
            />
            Auto 5s
          </button>

          {/* Manual Refresh */}
          <button
            type="button"
            onClick={onManualRefresh}
            disabled={isRefreshing}
            aria-label="Refresh metrics now"
            className="inline-flex items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-900 px-2.5 py-1.5 text-xs font-medium text-slate-200 hover:bg-slate-800 disabled:opacity-60"
          >
            <RefreshCw
              className={`h-3.5 w-3.5 ${isRefreshing ? "animate-spin" : ""}`}
              aria-hidden="true"
            />
            <span className="hidden sm:inline">Sync</span>
          </button>

          {/* Last Synced UTC */}
          <span className="font-mono-tabular hidden items-center gap-1.5 rounded-lg border border-slate-800 bg-slate-900/70 px-2.5 py-1.5 text-xs text-slate-300 md:inline-flex">
            <Clock className="h-3.5 w-3.5 text-slate-400" aria-hidden="true" />
            {lastSynced ? formatUtcClock(lastSynced) : "Syncing..."}
          </span>
        </div>
      </div>

      {/* Render Cold-Start Auto-Retry Banner */}
      {apiStatus === "waking" && (
        <div
          role="status"
          aria-live="polite"
          className="mx-auto mt-3 flex max-w-7xl items-center justify-between gap-3 rounded-xl border border-amber-500/30 border-l-4 border-l-amber-400 bg-amber-500/10 px-3.5 py-2 text-xs text-amber-200"
        >
          <span className="flex items-center gap-2">
            <AlertCircle className="h-4 w-4 shrink-0 text-amber-400" aria-hidden="true" />
            <span>
              <strong>Render Cold Start:</strong> Waking up FastAPI &amp; DuckDB container (can
              take up to 60s on the free tier). Auto-retrying automatically...
            </span>
          </span>
          <span className="font-mono-tabular shrink-0 text-amber-300">Auto-retry 4s</span>
        </div>
      )}
    </header>
  );
}
