export type ApiStatus = "ok" | "waking" | "offline";

export type DashboardView = "analytics" | "quarantine" | "copilot";

export interface HealthResponse {
  status: string;
  tables_available: {
    gold_metrics: boolean;
    quarantine: boolean;
  };
  gold_rows: number;
  quarantine_rows: number;
  environment: string;
  memory_rss_mb: number;
  timestamp: string;
}

export interface OverviewMetricsResponse {
  live_revenue: number;
  orders_per_min: number;
  total_orders: number;
  active_sessions: number;
  conversion_rate: number;
  cart_abandonment_rate: number;
  payment_failure_rate: number;
  payment_failure_spikes: number;
  quarantined_records: number;
  page_views: number;
  add_to_carts: number;
  checkouts: number;
  purchases: number;
  cart_abandonments: number;
  payment_failures: number;
  window_minutes: number | null;
  has_data: boolean;
}

export interface CategoryMetric {
  category: string;
  revenue: number;
  purchases: number;
  page_views: number;
  add_to_carts: number;
  cart_abandonments: number;
  payment_failures: number;
  conversion_rate: number;
  cart_abandonment_rate: number;
  avg_order_value: number;
}

export interface RevenueTrendPoint {
  window_start: string;
  window_end: string;
  revenue: number;
  purchases: number;
  page_views: number;
  cart_abandonment_rate: number;
  payment_failures: number;
  payment_failure_spike: boolean;
}

export interface CategoriesResponse {
  minutes: number;
  categories: CategoryMetric[];
  revenue_trend: RevenueTrendPoint[];
  has_data: boolean;
}

export interface FailureReasonCount {
  failure_reason: string;
  count: number;
}

export interface QuarantinedRecord {
  event_id: string | null;
  session_id: string | null;
  event_type: string | null;
  category: string | null;
  price: number | null;
  quantity: number | null;
  event_timestamp: string | null;
  failure_reason: string;
  quarantined_at: string | null;
  raw_payload: string | null;
}

export interface QuarantineResponse {
  total_quarantined: number;
  failure_breakdown: FailureReasonCount[];
  recent_records: QuarantinedRecord[];
  has_data: boolean;
}

export interface AIAskResponse {
  question: string;
  sql: string;
  columns: string[];
  rows: Array<Record<string, unknown>>;
  row_count: number;
  insight: string;
  provider_used: string;
  execution_ms: number;
}
