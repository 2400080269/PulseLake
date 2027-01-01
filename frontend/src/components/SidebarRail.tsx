import {
  Activity,
  Database,
  Settings2,
  ShieldAlert,
  Sparkles,
  X,
  Zap,
} from "lucide-react";
import { useState } from "react";
import type { ApiStatus, DashboardView, HealthResponse } from "../types/api";
import { formatNumber } from "../lib/format";

interface SidebarRailProps {
  activeView: DashboardView;
  onSelectView: (view: DashboardView) => void;
  quarantinedCount: number;
  health: HealthResponse | null;
  apiStatus: ApiStatus;
  apiBase: string;
  onUpdateApiBase: (nextUrl: string) => void;
  mobileOpen: boolean;
  onCloseMobile: () => void;
}

const NAV_ITEMS: Array<{
  id: DashboardView;
  label: string;
  description: string;
  icon: typeof Activity;
}> = [
  {
    id: "analytics",
    label: "Live Analytics",
    description: "KPIs, revenue & funnel",
    icon: Activity,
  },
  {
    id: "quarantine",
    label: "Data Quality & Quarantine",
    description: "Silver DLQ inspection",
    icon: ShieldAlert,
  },
  {
    id: "copilot",
    label: "AI Insights Copilot",
    description: "Natural language to SQL",
    icon: Sparkles,
  },
];

export function SidebarRail({
  activeView,
  onSelectView,
  quarantinedCount,
  health,
  apiStatus,
  apiBase,
  onUpdateApiBase,
  mobileOpen,
  onCloseMobile,
}: SidebarRailProps) {
  const [settingsOpen, setSettingsOpen] = useState(false);
  const [draftUrl, setDraftUrl] = useState(apiBase);

  const handleApplyEndpoint = (e: React.FormEvent) => {
    e.preventDefault();
    const cleaned = draftUrl.trim().replace(/\/+$/, "");
    if (cleaned) {
      onUpdateApiBase(cleaned);
    }
  };

  return (
    <>
      {mobileOpen && (
        <div
          className="fixed inset-0 z-40 bg-black/60 backdrop-blur-xs lg:hidden"
          onClick={onCloseMobile}
          aria-hidden="true"
        />
      )}

      <aside
        aria-label="Workspace navigation"
        className={`fixed inset-y-0 left-0 z-50 flex w-72 flex-col border-r border-slate-800/80 bg-[#0D1320] px-4 py-5 transition-transform duration-200 lg:static lg:w-64 lg:translate-x-0 ${
          mobileOpen ? "translate-x-0" : "-translate-x-full"
        }`}
      >
        {/* Brand Header */}
        <div className="mb-6 flex items-center justify-between px-2">
          <div className="flex items-center gap-2.5">
            <div className="flex h-9 w-9 items-center justify-center rounded-xl border border-emerald-500/30 bg-emerald-500/15 text-emerald-400">
              <Zap className="h-5 w-5" aria-hidden="true" />
            </div>
            <div>
              <div className="text-base font-bold tracking-tight text-slate-50">PulseLake</div>
              <div className="text-[11px] font-medium text-slate-400">
                Medallion Lakehouse
              </div>
            </div>
          </div>

          <button
            type="button"
            onClick={onCloseMobile}
            aria-label="Close navigation menu"
            className="rounded-lg p-1.5 text-slate-400 hover:bg-slate-800 hover:text-slate-100 lg:hidden"
          >
            <X className="h-4 w-4" aria-hidden="true" />
          </button>
        </div>

        {/* Navigation Links */}
        <nav aria-label="Primary" className="flex-1 space-y-1.5">
          <div className="px-2 pb-1 text-[11px] font-semibold tracking-wider text-slate-500 uppercase">
            Platform Views
          </div>
          {NAV_ITEMS.map((item) => {
            const Icon = item.icon;
            const active = activeView === item.id;
            return (
              <button
                key={item.id}
                type="button"
                aria-current={active ? "page" : undefined}
                onClick={() => {
                  onSelectView(item.id);
                  onCloseMobile();
                }}
                className={`group flex w-full items-center justify-between rounded-xl px-3 py-2.5 text-left transition ${
                  active
                    ? "border border-slate-700/90 bg-slate-800/90 text-slate-50 shadow-sm"
                    : "border border-transparent text-slate-400 hover:bg-slate-800/40 hover:text-slate-200"
                }`}
              >
                <span className="flex items-center gap-3">
                  <Icon
                    className={`h-4 w-4 shrink-0 ${
                      active ? "text-emerald-400" : "text-slate-400 group-hover:text-slate-200"
                    }`}
                    aria-hidden="true"
                  />
                  <span>
                    <span className="block text-sm font-medium leading-tight">
                      {item.label}
                    </span>
                    <span className="mt-0.5 block text-[11px] text-slate-500">
                      {item.description}
                    </span>
                  </span>
                </span>

                {item.id === "quarantine" && quarantinedCount > 0 && (
                  <span className="font-mono-tabular rounded-full border border-rose-500/30 bg-rose-500/15 px-2 py-0.5 text-[11px] font-semibold text-rose-300">
                    {formatNumber(quarantinedCount)}
                  </span>
                )}
              </button>
            );
          })}
        </nav>

        {/* Bottom Lakehouse Telemetry & Endpoint Config */}
        <div className="mt-4 space-y-3 border-t border-slate-800/80 pt-4">
          <div className="rounded-xl border border-slate-800/90 bg-slate-900/70 p-3">
            <div className="mb-2 flex items-center justify-between text-xs font-semibold text-slate-300">
              <span className="flex items-center gap-1.5">
                <Database className="h-3.5 w-3.5 text-sky-400" aria-hidden="true" />
                Delta Serving
              </span>
              <span
                className={`font-mono-tabular text-[11px] ${
                  apiStatus === "ok"
                    ? "text-emerald-400"
                    : apiStatus === "waking"
                      ? "text-amber-400"
                      : "text-rose-400"
                }`}
              >
                {apiStatus === "ok" ? "Online" : apiStatus === "waking" ? "Waking" : "Offline"}
              </span>
            </div>
            <dl className="grid grid-cols-2 gap-2 text-[11px]">
              <div>
                <dt className="text-slate-500">Gold Windows</dt>
                <dd className="font-mono-tabular font-semibold text-slate-200">
                  {health ? formatNumber(health.gold_rows) : "—"}
                </dd>
              </div>
              <div>
                <dt className="text-slate-500">API RSS</dt>
                <dd className="font-mono-tabular font-semibold text-slate-200">
                  {health ? `${health.memory_rss_mb.toFixed(1)} MB` : "—"}
                </dd>
              </div>
            </dl>
          </div>

          <div>
            <button
              type="button"
              aria-expanded={settingsOpen}
              onClick={() => setSettingsOpen((prev) => !prev)}
              className="flex w-full items-center justify-between rounded-lg border border-slate-800 bg-slate-900/50 px-3 py-2 text-xs font-medium text-slate-300 hover:border-slate-700 hover:text-slate-100"
            >
              <span className="flex items-center gap-2">
                <Settings2 className="h-3.5 w-3.5 text-slate-400" aria-hidden="true" />
                API Endpoint
              </span>
              <span className="text-[11px] text-slate-500">
                {settingsOpen ? "Hide" : "Edit"}
              </span>
            </button>

            {settingsOpen && (
              <form
                onSubmit={handleApplyEndpoint}
                className="mt-2 space-y-2 rounded-xl border border-slate-800 bg-slate-900/90 p-3"
              >
                <label
                  htmlFor="api-base-input"
                  className="block text-[11px] font-medium text-slate-400"
                >
                  FastAPI Base URL
                </label>
                <input
                  id="api-base-input"
                  type="url"
                  value={draftUrl}
                  onChange={(e) => setDraftUrl(e.target.value)}
                  className="w-full rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-100 placeholder:text-slate-500"
                  placeholder="https://pulselake-api.onrender.com"
                />
                <button
                  type="submit"
                  className="w-full rounded-lg bg-sky-500/20 px-2.5 py-1.5 text-xs font-semibold text-sky-300 hover:bg-sky-500/30"
                >
                  Apply Endpoint
                </button>
              </form>
            )}
          </div>
        </div>
      </aside>
    </>
  );
}
