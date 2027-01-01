import {
  Activity,
  AlertTriangle,
  DollarSign,
  Percent,
  ShieldAlert,
  ShoppingBag,
  ShoppingCart,
} from "lucide-react";
import {
  Area,
  AreaChart,
  Bar,
  BarChart,
  CartesianGrid,
  Cell,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import type { CategoriesResponse, OverviewMetricsResponse } from "../types/api";
import { formatCurrency, formatNumber, formatPercent, formatWindowTick } from "../lib/format";

interface LiveAnalyticsViewProps {
  overview: OverviewMetricsResponse | null;
  categoriesData: CategoriesResponse | null;
  isLoading: boolean;
}

interface ChartTooltipPayloadItem {
  name?: string;
  value?: number;
  payload?: Record<string, unknown>;
}

interface CustomTooltipProps {
  active?: boolean;
  payload?: ChartTooltipPayloadItem[];
  label?: string;
}

function RevenueTooltip({ active, payload, label }: CustomTooltipProps) {
  if (!active || !payload?.length) {
    return null;
  }
  const row = payload[0]?.payload ?? {};
  const rev = Number(row.revenue ?? 0);
  const purchases = Number(row.purchases ?? 0);
  const failures = Number(row.payment_failures ?? 0);
  return (
    <div className="rounded-xl border border-slate-700 bg-slate-950/95 px-3 py-2 text-xs shadow-xl">
      <div className="font-mono-tabular mb-1 font-semibold text-slate-200">{label} UTC</div>
      <div className="font-mono-tabular text-emerald-400">
        Revenue: {formatCurrency(rev)}
      </div>
      <div className="font-mono-tabular text-slate-300">Orders: {formatNumber(purchases)}</div>
      <div className="font-mono-tabular text-rose-300">
        Payment Failures: {formatNumber(failures)}
      </div>
    </div>
  );
}

function FunnelTooltip({ active, payload }: CustomTooltipProps) {
  if (!active || !payload?.length) {
    return null;
  }
  const row = payload[0]?.payload ?? {};
  const stage = String(row.stage ?? "");
  const count = Number(row.count ?? 0);
  const pct = Number(row.pct ?? 0);
  return (
    <div className="rounded-xl border border-slate-700 bg-slate-950/95 px-3 py-2 text-xs shadow-xl">
      <div className="mb-1 font-semibold text-slate-100">{stage}</div>
      <div className="font-mono-tabular text-sky-300">Events: {formatNumber(count)}</div>
      <div className="font-mono-tabular text-slate-300">Of Page Views: {pct.toFixed(1)}%</div>
    </div>
  );
}

function CategoryTooltip({ active, payload }: CustomTooltipProps) {
  if (!active || !payload?.length) {
    return null;
  }
  const row = payload[0]?.payload ?? {};
  const category = String(row.category ?? "");
  const revenue = Number(row.revenue ?? 0);
  const purchases = Number(row.purchases ?? 0);
  const conv = Number(row.conversion_rate ?? 0);
  return (
    <div className="rounded-xl border border-slate-700 bg-slate-950/95 px-3 py-2 text-xs shadow-xl">
      <div className="mb-1 font-semibold text-slate-100">{category}</div>
      <div className="font-mono-tabular text-emerald-400">
        Revenue: {formatCurrency(revenue)}
      </div>
      <div className="font-mono-tabular text-slate-300">Orders: {formatNumber(purchases)}</div>
      <div className="font-mono-tabular text-indigo-300">
        Conversion: {formatPercent(conv)}
      </div>
    </div>
  );
}

const FUNNEL_COLORS = ["#3B82F6", "#6366F1", "#8B5CF6", "#10B981"];

export function LiveAnalyticsView({
  overview,
  categoriesData,
  isLoading,
}: LiveAnalyticsViewProps) {
  if (isLoading && !overview) {
    return (
      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-5">
        {Array.from({ length: 5 }).map((_, idx) => (
          <div
            key={idx}
            className="h-28 animate-pulse rounded-xl border border-slate-800 bg-slate-900/60"
          />
        ))}
      </div>
    );
  }

  const kpis = [
    {
      label: "Live Revenue",
      value: overview ? formatCurrency(overview.live_revenue) : "$0.00",
      sub: overview ? `${formatNumber(overview.total_orders)} completed orders` : "Awaiting data",
      borderClass: "border-t-emerald-500",
      iconClass: "text-emerald-400 bg-emerald-500/10",
      icon: DollarSign,
    },
    {
      label: "Orders / Min",
      value: overview ? overview.orders_per_min.toFixed(2) : "0.00",
      sub: overview
        ? `${formatNumber(overview.active_sessions)} active sessions`
        : "Awaiting sessions",
      borderClass: "border-t-blue-500",
      iconClass: "text-blue-400 bg-blue-500/10",
      icon: ShoppingBag,
    },
    {
      label: "Conversion Rate",
      value: overview ? formatPercent(overview.conversion_rate) : "0.00%",
      sub: overview
        ? `${formatNumber(overview.purchases)} / ${formatNumber(overview.page_views)} views`
        : "View → Purchase",
      borderClass: "border-t-indigo-500",
      iconClass: "text-indigo-400 bg-indigo-500/10",
      icon: Percent,
    },
    {
      label: "Cart Abandonment",
      value: overview ? formatPercent(overview.cart_abandonment_rate) : "0.00%",
      sub: overview
        ? `${formatNumber(overview.cart_abandonments)} abandoned carts`
        : "Add-to-cart drop-off",
      borderClass: "border-t-amber-500",
      iconClass: "text-amber-400 bg-amber-500/10",
      icon: ShoppingCart,
    },
    {
      label: "Quarantined Records",
      value: overview ? formatNumber(overview.quarantined_records) : "0",
      sub: "Silver DLQ isolated",
      borderClass: "border-t-rose-500",
      iconClass: "text-rose-400 bg-rose-500/10",
      icon: ShieldAlert,
    },
  ];

  const trendPoints = (categoriesData?.revenue_trend ?? []).map((pt) => ({
    ...pt,
    timeLabel: formatWindowTick(pt.window_start),
  }));

  const pageViews = overview?.page_views ?? 0;
  const funnelData = [
    { stage: "Page Views", count: pageViews, pct: pageViews > 0 ? 100 : 0 },
    {
      stage: "Add to Cart",
      count: overview?.add_to_carts ?? 0,
      pct: pageViews > 0 ? ((overview?.add_to_carts ?? 0) / pageViews) * 100 : 0,
    },
    {
      stage: "Checkout",
      count: overview?.checkouts ?? 0,
      pct: pageViews > 0 ? ((overview?.checkouts ?? 0) / pageViews) * 100 : 0,
    },
    {
      stage: "Purchase",
      count: overview?.purchases ?? 0,
      pct: pageViews > 0 ? ((overview?.purchases ?? 0) / pageViews) * 100 : 0,
    },
  ];

  const categories = categoriesData?.categories ?? [];

  return (
    <div className="space-y-5">
      {/* 5 Glassmorphic KPI Cards */}
      <section aria-label="Key Performance Indicators">
        <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-5">
          {kpis.map((card) => {
            const Icon = card.icon;
            return (
              <div
                key={card.label}
                className={`rounded-xl border border-slate-800/90 border-t-[3px] ${card.borderClass} bg-gradient-to-b from-slate-900/95 to-slate-950/95 p-4 shadow-lg shadow-black/30`}
              >
                <div className="mb-2.5 flex items-center justify-between">
                  <span className="text-[11px] font-semibold tracking-wider text-slate-400 uppercase">
                    {card.label}
                  </span>
                  <span className={`rounded-lg p-1.5 ${card.iconClass}`}>
                    <Icon className="h-3.5 w-3.5" aria-hidden="true" />
                  </span>
                </div>
                <div className="font-mono-tabular text-2xl font-bold tracking-tight text-slate-50">
                  {card.value}
                </div>
                <div className="font-mono-tabular mt-1.5 text-xs text-slate-400">{card.sub}</div>
              </div>
            );
          })}
        </div>
      </section>

      {/* Compact Payment Failure Spike Alert Strip */}
      {overview && overview.payment_failure_spikes > 0 && (
        <div
          role="alert"
          className="flex flex-wrap items-center justify-between gap-2 rounded-xl border border-amber-500/25 border-l-[3px] border-l-amber-400 bg-amber-500/10 px-4 py-2.5 text-xs"
        >
          <span className="flex items-center gap-2 text-amber-100">
            <AlertTriangle className="h-4 w-4 shrink-0 text-amber-400" aria-hidden="true" />
            <span>
              <strong className="text-amber-300">Payment Failure Spike:</strong>{" "}
              {overview.payment_failure_spikes} window(s) crossed the 25% anomaly threshold.
            </span>
          </span>
          <span className="font-mono-tabular font-semibold text-amber-300">
            {formatPercent(overview.payment_failure_rate)} failure rate •{" "}
            {formatNumber(overview.payment_failures)} failed
          </span>
        </div>
      )}

      {/* Charts Grid */}
      {!categoriesData?.has_data ? (
        <div className="rounded-xl border border-slate-800 bg-slate-900/60 p-8 text-center">
          <Activity className="mx-auto mb-3 h-7 w-7 text-slate-500" aria-hidden="true" />
          <h2 className="text-sm font-semibold text-slate-200">
            Waiting for Gold Delta Metrics
          </h2>
          <p className="mx-auto mt-1 max-w-md text-xs text-slate-400">
            Once the streaming Medallion pipeline writes 1-minute Gold aggregates, live
            revenue curves, funnel drop-offs, and category breakdowns appear here automatically.
          </p>
        </div>
      ) : (
        <>
          <div className="grid grid-cols-1 gap-5 xl:grid-cols-5">
            {/* Revenue Over Time Area Chart */}
            <section
              aria-labelledby="rev-chart-title"
              className="rounded-xl border border-slate-800/90 bg-slate-900/70 p-5 xl:col-span-3"
            >
              <div className="mb-4 flex items-center justify-between">
                <div>
                  <h2 id="rev-chart-title" className="text-sm font-semibold text-slate-100">
                    Revenue Over Time
                  </h2>
                  <p className="text-xs text-slate-400">1-minute tumbling windows (UTC)</p>
                </div>
                <span className="font-mono-tabular rounded-md border border-emerald-500/25 bg-emerald-500/10 px-2 py-0.5 text-[11px] font-medium text-emerald-300">
                  {trendPoints.length} window(s)
                </span>
              </div>

              <div className="h-72 w-full">
                <ResponsiveContainer width="100%" height="100%">
                  <AreaChart data={trendPoints} margin={{ top: 8, right: 12, left: 0, bottom: 0 }}>
                    <defs>
                      <linearGradient id="emeraldRevGradient" x1="0" y1="0" x2="0" y2="1">
                        <stop offset="0%" stopColor="#10B981" stopOpacity={0.34} />
                        <stop offset="100%" stopColor="#10B981" stopOpacity={0.0} />
                      </linearGradient>
                    </defs>
                    <CartesianGrid strokeDasharray="3 3" stroke="rgba(148, 163, 184, 0.14)" />
                    <XAxis
                      dataKey="timeLabel"
                      stroke="#94A3B8"
                      tick={{ fill: "#CBD5E1", fontSize: 11 }}
                      tickLine={false}
                      axisLine={{ stroke: "rgba(148, 163, 184, 0.2)" }}
                    />
                    <YAxis
                      stroke="#94A3B8"
                      tick={{ fill: "#CBD5E1", fontSize: 11 }}
                      tickLine={false}
                      axisLine={false}
                      tickFormatter={(val: number) => `$${val.toLocaleString()}`}
                    />
                    <Tooltip content={<RevenueTooltip />} />
                    <Area
                      type="monotone"
                      dataKey="revenue"
                      stroke="#10B981"
                      strokeWidth={2.5}
                      fill="url(#emeraldRevGradient)"
                      dot={{ r: 4, fill: "#34D399", stroke: "#064E3B", strokeWidth: 1.5 }}
                      activeDot={{ r: 6, fill: "#34D399", stroke: "#ECFDF5", strokeWidth: 2 }}
                    />
                  </AreaChart>
                </ResponsiveContainer>
              </div>
            </section>

            {/* Horizontal Conversion Funnel */}
            <section
              aria-labelledby="funnel-chart-title"
              className="rounded-xl border border-slate-800/90 bg-slate-900/70 p-5 xl:col-span-2"
            >
              <div className="mb-4">
                <h2 id="funnel-chart-title" className="text-sm font-semibold text-slate-100">
                  E-Commerce Conversion Funnel
                </h2>
                <p className="text-xs text-slate-400">
                  Session progression from browse to purchase
                </p>
              </div>

              <div className="h-72 w-full">
                <ResponsiveContainer width="100%" height="100%">
                  <BarChart
                    data={funnelData}
                    layout="vertical"
                    margin={{ top: 4, right: 24, left: 16, bottom: 4 }}
                  >
                    <CartesianGrid
                      strokeDasharray="3 3"
                      horizontal={false}
                      stroke="rgba(148, 163, 184, 0.14)"
                    />
                    <XAxis
                      type="number"
                      tick={{ fill: "#CBD5E1", fontSize: 11 }}
                      tickLine={false}
                      axisLine={{ stroke: "rgba(148, 163, 184, 0.2)" }}
                    />
                    <YAxis
                      type="category"
                      dataKey="stage"
                      width={90}
                      tick={{ fill: "#F1F5F9", fontSize: 12, fontWeight: 500 }}
                      tickLine={false}
                      axisLine={false}
                    />
                    <Tooltip content={<FunnelTooltip />} cursor={{ fill: "rgba(148, 163, 184, 0.08)" }} />
                    <Bar dataKey="count" radius={[0, 8, 8, 0]} barSize={28}>
                      {funnelData.map((entry, idx) => (
                        <Cell key={entry.stage} fill={FUNNEL_COLORS[idx % FUNNEL_COLORS.length]} />
                      ))}
                    </Bar>
                  </BarChart>
                </ResponsiveContainer>
              </div>
            </section>
          </div>

          {/* Category Revenue Breakdown */}
          {categories.length > 0 && (
            <section
              aria-labelledby="cat-chart-title"
              className="rounded-xl border border-slate-800/90 bg-slate-900/70 p-5"
            >
              <div className="mb-4 flex flex-wrap items-center justify-between gap-2">
                <div>
                  <h2 id="cat-chart-title" className="text-sm font-semibold text-slate-100">
                    Category Revenue Breakdown
                  </h2>
                  <p className="text-xs text-slate-400">
                    Top revenue-generating product categories in lookback window
                  </p>
                </div>
                <span className="font-mono-tabular text-xs text-slate-400">
                  {categories.length} categories
                </span>
              </div>

              <div className="h-72 w-full">
                <ResponsiveContainer width="100%" height="100%">
                  <BarChart data={categories} margin={{ top: 8, right: 16, left: 0, bottom: 4 }}>
                    <CartesianGrid strokeDasharray="3 3" stroke="rgba(148, 163, 184, 0.14)" />
                    <XAxis
                      dataKey="category"
                      tick={{ fill: "#E2E8F0", fontSize: 12 }}
                      tickLine={false}
                      axisLine={{ stroke: "rgba(148, 163, 184, 0.2)" }}
                    />
                    <YAxis
                      tick={{ fill: "#CBD5E1", fontSize: 11 }}
                      tickLine={false}
                      axisLine={false}
                      tickFormatter={(val: number) => `$${val.toLocaleString()}`}
                    />
                    <Tooltip
                      content={<CategoryTooltip />}
                      cursor={{ fill: "rgba(148, 163, 184, 0.08)" }}
                    />
                    <Bar dataKey="revenue" fill="#3B82F6" radius={[6, 6, 0, 0]} maxBarSize={56} />
                  </BarChart>
                </ResponsiveContainer>
              </div>
            </section>
          )}
        </>
      )}
    </div>
  );
}
