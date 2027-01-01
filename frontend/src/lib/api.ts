import type {
  AIAskResponse,
  ApiStatus,
  CategoriesResponse,
  HealthResponse,
  OverviewMetricsResponse,
  QuarantineResponse,
} from "../types/api";

export const DEFAULT_API_BASE_URL = "https://pulselake-api.onrender.com";
const REQUEST_TIMEOUT_MS = 65_000;
const WAKING_HTTP_CODES = new Set([502, 503, 504]);

export function resolveApiBaseUrl(): string {
  const envUrl = (import.meta.env.VITE_API_BASE_URL as string | undefined)?.trim();
  if (envUrl) {
    return envUrl.replace(/\/+$/, "");
  }
  return DEFAULT_API_BASE_URL;
}

export interface ApiResult<T> {
  data: T | null;
  status: ApiStatus;
  errorMessage?: string;
}

async function fetchJsonWithStatus<T>(url: string): Promise<ApiResult<T>> {
  const controller = new AbortController();
  const timer = window.setTimeout(() => controller.abort(), REQUEST_TIMEOUT_MS);

  try {
    const response = await fetch(url, {
      method: "GET",
      headers: { Accept: "application/json" },
      signal: controller.signal,
    });

    if (WAKING_HTTP_CODES.has(response.status)) {
      return {
        data: null,
        status: "waking",
        errorMessage: `API returned HTTP ${response.status} while waking up.`,
      };
    }

    if (!response.ok) {
      return {
        data: null,
        status: "offline",
        errorMessage: `API returned HTTP ${response.status}.`,
      };
    }

    const payload = (await response.json()) as T;
    return { data: payload, status: "ok" };
  } catch (err) {
    const isColdOrNetwork =
      (err instanceof DOMException && err.name === "AbortError") ||
      err instanceof TypeError;
    return {
      data: null,
      status: isColdOrNetwork ? "waking" : "offline",
      errorMessage: err instanceof Error ? err.message : "Network request failed.",
    };
  } finally {
    window.clearTimeout(timer);
  }
}

export function fetchHealth(apiBase: string): Promise<ApiResult<HealthResponse>> {
  return fetchJsonWithStatus<HealthResponse>(`${apiBase.replace(/\/+$/, "")}/health`);
}

export function fetchOverview(
  apiBase: string,
  minutes: number,
): Promise<ApiResult<OverviewMetricsResponse>> {
  return fetchJsonWithStatus<OverviewMetricsResponse>(
    `${apiBase.replace(/\/+$/, "")}/api/metrics/overview?minutes=${minutes}`,
  );
}

export function fetchCategories(
  apiBase: string,
  minutes: number,
): Promise<ApiResult<CategoriesResponse>> {
  return fetchJsonWithStatus<CategoriesResponse>(
    `${apiBase.replace(/\/+$/, "")}/api/metrics/categories?minutes=${minutes}`,
  );
}

export function fetchQuarantine(
  apiBase: string,
  limit = 100,
): Promise<ApiResult<QuarantineResponse>> {
  return fetchJsonWithStatus<QuarantineResponse>(
    `${apiBase.replace(/\/+$/, "")}/api/quality/quarantine?limit=${limit}`,
  );
}

export async function askCopilot(apiBase: string, question: string): Promise<AIAskResponse> {
  const controller = new AbortController();
  const timer = window.setTimeout(() => controller.abort(), REQUEST_TIMEOUT_MS);

  try {
    const response = await fetch(`${apiBase.replace(/\/+$/, "")}/api/ai/ask`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Accept: "application/json",
      },
      body: JSON.stringify({ question }),
      signal: controller.signal,
    });

    if (!response.ok) {
      throw new Error(
        WAKING_HTTP_CODES.has(response.status)
          ? `API is still waking up (HTTP ${response.status}). Please retry in a few seconds.`
          : `AI Copilot request failed with HTTP ${response.status}.`,
      );
    }

    return (await response.json()) as AIAskResponse;
  } catch (err) {
    if (err instanceof DOMException && err.name === "AbortError") {
      throw new Error("Request timed out while waiting for Render cold start. Please retry.");
    }
    throw err;
  } finally {
    window.clearTimeout(timer);
  }
}
