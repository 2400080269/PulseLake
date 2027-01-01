"""PulseLake dark-mode executive SaaS analytics and AI Copilot dashboard."""

from __future__ import annotations

import html
import os
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

import httpx
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

DEFAULT_PROD_API_URL = "https://pulselake-api.onrender.com"
DEFAULT_REFRESH_SEC = int(os.getenv("DASHBOARD_REFRESH_SEC", "5"))
API_TIMEOUT_SEC = max(60.0, float(os.getenv("API_TIMEOUT_SEC", "65")))
WAKING_HTTP_CODES = {502, 503, 504}
PLOTLY_CONFIG: dict[str, Any] = {"displayModeBar": False}

PRESET_QUESTIONS: tuple[str, ...] = (
    "Why did cart abandonment spike?",
    "Top performing category right now?",
    "What bad records are in quarantine?",
    "Why did revenue drop in the last 5 minutes?",
)

SAAS_CSS = """
<style>
    @import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&family=JetBrains+Mono:wght@500;600;700&display=swap');

    html, body, [class*="css"], .stApp {
        font-family: 'Inter', -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
        background-color: #090D16;
        color: #F8FAFC;
    }

    .block-container {
        padding-top: 1.4rem;
        padding-bottom: 2rem;
        max-width: 1440px;
    }

    section[data-testid="stSidebar"] {
        background-color: #0D1320;
        border-right: 1px solid rgba(148, 163, 184, 0.12);
    }

    /* Executive Header & Status Bar */
    .exec-header {
        display: flex;
        flex-wrap: wrap;
        align-items: center;
        justify-content: space-between;
        gap: 12px;
        padding: 14px 18px;
        margin-bottom: 18px;
        background: linear-gradient(135deg, rgba(17, 24, 39, 0.92), rgba(15, 23, 42, 0.96));
        border: 1px solid rgba(148, 163, 184, 0.16);
        border-radius: 14px;
    }
    .exec-title {
        font-size: 1.4rem;
        font-weight: 700;
        letter-spacing: -0.02em;
        color: #F8FAFC;
        margin: 0;
        line-height: 1.2;
    }
    .exec-subtitle {
        font-size: 0.82rem;
        color: #94A3B8;
        margin-top: 3px;
    }
    .exec-pills {
        display: flex;
        flex-wrap: wrap;
        align-items: center;
        gap: 8px;
    }
    .pill {
        display: inline-flex;
        align-items: center;
        gap: 7px;
        padding: 5px 11px;
        border-radius: 999px;
        font-size: 0.76rem;
        font-weight: 600;
        letter-spacing: 0.02em;
        font-variant-numeric: tabular-nums;
    }
    .pill-live {
        background: rgba(16, 185, 129, 0.14);
        color: #34D399;
        border: 1px solid rgba(16, 185, 129, 0.35);
    }
    .pill-waking {
        background: rgba(245, 158, 11, 0.14);
        color: #FBBF24;
        border: 1px solid rgba(245, 158, 11, 0.35);
    }
    .pill-offline {
        background: rgba(244, 63, 94, 0.14);
        color: #FB7185;
        border: 1px solid rgba(244, 63, 94, 0.35);
    }
    .pill-env {
        background: rgba(59, 130, 246, 0.12);
        color: #93C5FD;
        border: 1px solid rgba(59, 130, 246, 0.28);
    }
    .pill-sync {
        background: rgba(148, 163, 184, 0.10);
        color: #CBD5E1;
        border: 1px solid rgba(148, 163, 184, 0.22);
        font-family: 'JetBrains Mono', monospace;
    }
    .pulse-dot {
        width: 8px;
        height: 8px;
        border-radius: 50%;
        background-color: #10B981;
        box-shadow: 0 0 0 0 rgba(16, 185, 129, 0.7);
        animation: pulselake-pulse 2s infinite;
    }
    .amber-dot {
        width: 8px;
        height: 8px;
        border-radius: 50%;
        background-color: #F59E0B;
    }
    .rose-dot {
        width: 8px;
        height: 8px;
        border-radius: 50%;
        background-color: #F43F5E;
    }
    @keyframes pulselake-pulse {
        0% { box-shadow: 0 0 0 0 rgba(16, 185, 129, 0.7); }
        70% { box-shadow: 0 0 0 6px rgba(16, 185, 129, 0); }
        100% { box-shadow: 0 0 0 0 rgba(16, 185, 129, 0); }
    }

    /* Pro Glassmorphic KPI Cards */
    .kpi-card {
        background: linear-gradient(180deg, rgba(17, 24, 39, 0.94), rgba(15, 23, 42, 0.98));
        border: 1px solid rgba(148, 163, 184, 0.16);
        border-radius: 12px;
        padding: 14px 16px 13px 16px;
        box-shadow: 0 8px 24px rgba(0, 0, 0, 0.28);
        min-height: 108px;
    }
    .kpi-emerald { border-top: 3px solid #10B981; }
    .kpi-blue { border-top: 3px solid #3B82F6; }
    .kpi-indigo { border-top: 3px solid #6366F1; }
    .kpi-amber { border-top: 3px solid #F59E0B; }
    .kpi-rose { border-top: 3px solid #F43F5E; }

    .kpi-label {
        font-size: 0.74rem;
        font-weight: 600;
        text-transform: uppercase;
        letter-spacing: 0.06em;
        color: #94A3B8;
        margin-bottom: 6px;
    }
    .kpi-value {
        font-family: 'JetBrains Mono', 'Inter', monospace;
        font-variant-numeric: tabular-nums;
        font-size: 1.62rem;
        font-weight: 700;
        color: #F8FAFC;
        line-height: 1.2;
    }
    .kpi-sub {
        font-size: 0.76rem;
        color: #94A3B8;
        margin-top: 6px;
        font-variant-numeric: tabular-nums;
    }

    /* Compact Left-Bordered Spike Alert Strip */
    .alert-strip {
        display: flex;
        align-items: center;
        justify-content: space-between;
        gap: 12px;
        padding: 9px 14px;
        margin: 12px 0 6px 0;
        background: rgba(245, 158, 11, 0.09);
        border: 1px solid rgba(245, 158, 11, 0.22);
        border-left: 3px solid #F59E0B;
        border-radius: 8px;
        color: #FDE68A;
        font-size: 0.84rem;
        font-weight: 500;
    }
    .alert-strip strong {
        color: #FBBF24;
    }
    .alert-meta {
        font-family: 'JetBrains Mono', monospace;
        font-size: 0.78rem;
        color: #FCD34D;
        font-variant-numeric: tabular-nums;
    }

    /* Tabs Polish */
    button[data-baseweb="tab"] {
        font-weight: 600;
        color: #94A3B8;
    }
    button[data-baseweb="tab"][aria-selected="true"] {
        color: #F8FAFC;
    }
</style>
"""


def resolve_api_base_url() -> str:
    """Resolve API_BASE_URL from st.secrets first, then env var, then Render API."""
    try:
        secret_val = st.secrets.get("API_BASE_URL")
        if isinstance(secret_val, str) and secret_val.strip():
            return secret_val.strip().rstrip("/")
    except Exception:
        pass

    env_val = os.getenv("API_BASE_URL", "").strip()
    if env_val:
        return env_val.rstrip("/")
    return DEFAULT_PROD_API_URL


def fetch_json_status(
    api_base: str,
    endpoint: str,
    params: dict[str, Any] | None = None,
    timeout_sec: float = API_TIMEOUT_SEC,
) -> tuple[dict[str, Any] | None, str]:
    """GET JSON payload from FastAPI backend, classifying cold-start vs offline errors."""
    url = f"{api_base.rstrip('/')}{endpoint}"
    timeout = httpx.Timeout(timeout_sec, connect=min(timeout_sec, 30.0))
    try:
        with httpx.Client(timeout=timeout) as client:
            resp = client.get(url, params=params)
            if resp.status_code in WAKING_HTTP_CODES:
                return None, "waking"
            resp.raise_for_status()
            return resp.json(), "ok"
    except (httpx.TimeoutException, httpx.ConnectError):
        return None, "waking"
    except httpx.HTTPError:
        return None, "offline"


def fetch_json(
    api_base: str,
    endpoint: str,
    params: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    """GET JSON payload from FastAPI backend, returning None if unreachable."""
    data, _ = fetch_json_status(api_base, endpoint, params=params)
    return data


def post_ai_question(
    api_base: str,
    question: str,
    timeout_sec: float = API_TIMEOUT_SEC,
) -> dict[str, Any]:
    """Send a natural language question to the FastAPI AI Copilot endpoint."""
    url = f"{api_base.rstrip('/')}/api/ai/ask"
    timeout = httpx.Timeout(timeout_sec, connect=min(timeout_sec, 30.0))
    with httpx.Client(timeout=timeout) as client:
        resp = client.post(url, json={"question": question})
        resp.raise_for_status()
        return resp.json()


def _apply_saas_layout(fig: go.Figure, title: str, height: int = 360) -> go.Figure:
    """Apply high-contrast transparent SaaS styling to Plotly figures."""
    fig.update_layout(
        title={"text": title, "font": {"size": 15, "color": "#F8FAFC"}, "x": 0.01},
        template="plotly_dark",
        height=height,
        paper_bgcolor="rgba(0, 0, 0, 0)",
        plot_bgcolor="rgba(0, 0, 0, 0)",
        font={"family": "Inter, sans-serif", "color": "#E2E8F0", "size": 12},
        margin={"l": 16, "r": 16, "t": 48, "b": 20},
        hoverlabel={
            "bgcolor": "#0F172A",
            "bordercolor": "#334155",
            "font": {"color": "#F8FAFC", "size": 12},
        },
        xaxis={
            "color": "#E2E8F0",
            "tickfont": {"color": "#CBD5E1", "size": 11},
            "title_font": {"color": "#E2E8F0", "size": 12},
            "gridcolor": "rgba(148, 163, 184, 0.15)",
            "griddash": "dot",
            "zeroline": False,
            "showline": True,
            "linecolor": "rgba(148, 163, 184, 0.2)",
        },
        yaxis={
            "color": "#E2E8F0",
            "tickfont": {"color": "#CBD5E1", "size": 11},
            "title_font": {"color": "#E2E8F0", "size": 12},
            "gridcolor": "rgba(148, 163, 184, 0.15)",
            "griddash": "dot",
            "zeroline": False,
            "showline": False,
        },
    )
    return fig


def render_executive_header(
    health_data: dict[str, Any] | None,
    health_status: str,
) -> None:
    """Render top executive header bar with status pill, environment, and UTC sync time."""
    if health_data and health_data.get("status") == "ok":
        status_pill = (
            '<span class="pill pill-live"><span class="pulse-dot"></span>LIVE</span>'
        )
        raw_env = str(health_data.get("environment") or "production").strip().title()
    elif health_status == "waking":
        status_pill = (
            '<span class="pill pill-waking"><span class="amber-dot"></span>WAKING UP</span>'
        )
        raw_env = "Production"
    else:
        status_pill = (
            '<span class="pill pill-offline"><span class="rose-dot"></span>OFFLINE</span>'
        )
        raw_env = "Disconnected"

    env_label = html.escape(f"{raw_env} • Delta Lake")
    synced_at = datetime.now(UTC).strftime("%H:%M:%S UTC")

    st.markdown(
        f"""
        <div class="exec-header">
            <div>
                <div class="exec-title">⚡ PulseLake Executive Analytics</div>
                <div class="exec-subtitle">
                    Real-Time E-Commerce Medallion Lakehouse • DuckDB Serving & AI Copilot
                </div>
            </div>
            <div class="exec-pills">
                {status_pill}
                <span class="pill pill-env">{env_label}</span>
                <span class="pill pill-sync">Synced {synced_at}</span>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def _kpi_card_html(accent: str, label: str, value: str, sub: str) -> str:
    return (
        f'<div class="kpi-card kpi-{accent}">'
        f'<div class="kpi-label">{html.escape(label)}</div>'
        f'<div class="kpi-value">{html.escape(value)}</div>'
        f'<div class="kpi-sub">{html.escape(sub)}</div>'
        f"</div>"
    )


def render_kpi_row(
    overview: dict[str, Any] | None,
    api_base: str,
    status: str = "ok",
) -> None:
    """Render 5 top-accented glassmorphic KPI cards and compact spike strip."""
    if overview is None:
        if status == "waking":
            st.info(
                f"PulseLake API at `{api_base}` is waking up (Render free-tier cold starts can "
                "take up to 60s). Hang tight—data will appear automatically once ready.",
                icon="⏳",
            )
        else:
            st.error(
                f"Cannot reach FastAPI backend at `{api_base}`. "
                "Open Connection & Controls in the sidebar to check the endpoint URL."
            )
        return

    cards = [
        (
            "emerald",
            "Live Revenue",
            f"${overview['live_revenue']:,.2f}",
            f"{overview.get('total_orders', 0):,} completed orders",
        ),
        (
            "blue",
            "Orders / Min",
            f"{overview['orders_per_min']:.2f}",
            f"{overview.get('active_sessions', 0):,} active sessions",
        ),
        (
            "indigo",
            "Conversion Rate",
            f"{overview['conversion_rate']:.2f}%",
            f"{overview.get('purchases', 0):,} / {overview.get('page_views', 0):,} views",
        ),
        (
            "amber",
            "Cart Abandonment",
            f"{overview['cart_abandonment_rate']:.2f}%",
            f"{overview.get('cart_abandonments', 0):,} abandoned carts",
        ),
        (
            "rose",
            "Quarantined Records",
            f"{overview['quarantined_records']:,}",
            "Silver DLQ isolated",
        ),
    ]

    cols = st.columns(5)
    for col, (accent, label, val, sub) in zip(cols, cards, strict=True):
        col.markdown(_kpi_card_html(accent, label, val, sub), unsafe_allow_html=True)

    spikes = int(overview.get("payment_failure_spikes", 0))
    if spikes > 0:
        fail_rate = float(overview.get("payment_failure_rate", 0.0))
        failures = int(overview.get("payment_failures", 0))
        st.markdown(
            f"""
            <div class="alert-strip">
                <span>⚠️ <strong>Payment Failure Spike:</strong> {spikes} window(s) exceeded
                the 25% anomaly threshold</span>
                <span class="alert-meta">{fail_rate:.2f}% failure rate • {failures} failed</span>
            </div>
            """,
            unsafe_allow_html=True,
        )


def render_live_analytics(
    overview: dict[str, Any] | None,
    categories_data: dict[str, Any] | None,
) -> None:
    """Render high-contrast revenue trend, conversion funnel, and category breakdown."""
    if overview is None or categories_data is None:
        st.info("Waiting for PulseLake API response (cold starts may take up to 60s)...")
        return

    if not categories_data.get("has_data"):
        st.info(
            "Connected to PulseLake API, waiting for Gold Delta metrics. Run the producer and "
            "Medallion pipeline to stream events into Delta Lake."
        )
        return

    trend = categories_data.get("revenue_trend", [])
    categories = categories_data.get("categories", [])

    col_left, col_right = st.columns((3, 2))
    with col_left:
        with st.container(border=True):
            trend_df = pd.DataFrame(trend)
            fig_rev = go.Figure(
                go.Scatter(
                    x=trend_df["window_start"],
                    y=trend_df["revenue"],
                    mode="lines+markers",
                    name="Revenue",
                    line={"color": "#10B981", "width": 2.5, "shape": "spline"},
                    marker={
                        "size": 7,
                        "color": "#34D399",
                        "line": {"color": "#064E3B", "width": 1.5},
                    },
                    fill="tozeroy",
                    fillgradient={
                        "type": "vertical",
                        "colorscale": [
                            (0.0, "rgba(16, 185, 129, 0.0)"),
                            (1.0, "rgba(16, 185, 129, 0.28)"),
                        ],
                    },
                    hovertemplate="<b>%{x}</b><br>Revenue: $%{y:,.2f}<extra></extra>",
                )
            )
            _apply_saas_layout(fig_rev, "Revenue Over Time (1-Min Windows)")
            fig_rev.update_layout(hovermode="x unified")
            fig_rev.update_yaxes(tickprefix="$", title_text="Revenue (USD)")
            fig_rev.update_xaxes(title_text="Window Start")
            st.plotly_chart(fig_rev, width="stretch", config=PLOTLY_CONFIG)

    with col_right:
        with st.container(border=True):
            funnel_stages = ["Page Views", "Add to Cart", "Checkout", "Purchase"]
            funnel_values = [
                overview.get("page_views", 0),
                overview.get("add_to_carts", 0),
                overview.get("checkouts", 0),
                overview.get("purchases", 0),
            ]
            fig_funnel = go.Figure(
                go.Funnel(
                    y=funnel_stages,
                    x=funnel_values,
                    textinfo="value+percent initial",
                    textposition="inside",
                    textfont={
                        "color": "#F8FAFC",
                        "size": 12,
                        "family": "JetBrains Mono, monospace",
                    },
                    insidetextfont={"color": "#F8FAFC"},
                    outsidetextfont={"color": "#E2E8F0"},
                    marker={
                        "color": ["#3B82F6", "#6366F1", "#8B5CF6", "#10B981"],
                        "line": {"width": 1, "color": "rgba(248, 250, 252, 0.22)"},
                    },
                    connector={
                        "fillcolor": "rgba(148, 163, 184, 0.06)",
                        "line": {"color": "rgba(148, 163, 184, 0.2)", "width": 1},
                    },
                    hovertemplate="<b>%{y}</b><br>Events: %{x:,}<extra></extra>",
                )
            )
            _apply_saas_layout(fig_funnel, "E-Commerce Conversion Funnel")
            fig_funnel.update_yaxes(
                tickfont={"color": "#F8FAFC", "size": 12},
                showgrid=False,
            )
            fig_funnel.update_xaxes(showgrid=False, showticklabels=False, showline=False)
            st.plotly_chart(fig_funnel, width="stretch", config=PLOTLY_CONFIG)

    if categories:
        with st.container(border=True):
            cat_df = pd.DataFrame(categories)
            fig_cat = px.bar(
                cat_df,
                x="category",
                y="revenue",
                color="conversion_rate",
                text="purchases",
                color_continuous_scale="Tealgrn",
            )
            fig_cat.update_traces(
                texttemplate="%{text} orders",
                textposition="outside",
                textfont={"color": "#F8FAFC", "size": 12},
                marker_line_color="rgba(248, 250, 252, 0.15)",
                marker_line_width=1,
            )
            _apply_saas_layout(fig_cat, "Top Categories by Revenue", height=350)
            fig_cat.update_yaxes(tickprefix="$", title_text="Revenue (USD)")
            fig_cat.update_xaxes(title_text="")
            fig_cat.update_coloraxes(
                colorbar={
                    "title": {"text": "Conv %", "font": {"color": "#E2E8F0"}},
                    "tickfont": {"color": "#CBD5E1"},
                }
            )
            st.plotly_chart(fig_cat, width="stretch", config=PLOTLY_CONFIG)


def render_data_quality(quarantine_data: dict[str, Any] | None) -> None:
    """Render Silver Quarantine failure breakdown and recent invalid records table."""
    if quarantine_data is None:
        st.info("Waiting for PulseLake API response (cold starts may take up to 60s)...")
        return

    if not quarantine_data.get("has_data"):
        st.success("Zero quarantined records recorded so far.")
        return

    breakdown = quarantine_data.get("failure_breakdown", [])
    recent = quarantine_data.get("recent_records", [])

    col_chart, col_stats = st.columns((2, 1))
    with col_chart:
        with st.container(border=True):
            bdf = pd.DataFrame(breakdown)
            fig_q = px.bar(
                bdf,
                x="failure_reason",
                y="count",
                color="count",
                text="count",
                color_continuous_scale="Reds",
            )
            fig_q.update_traces(
                textposition="outside",
                textfont={"color": "#F8FAFC", "size": 12},
            )
            _apply_saas_layout(fig_q, "Quarantined Records by Failure Reason", height=320)
            fig_q.update_xaxes(title_text="Validation Rule")
            fig_q.update_yaxes(title_text="Quarantined Rows")
            fig_q.update_coloraxes(showscale=False)
            st.plotly_chart(fig_q, width="stretch", config=PLOTLY_CONFIG)

    with col_stats:
        with st.container(border=True):
            st.markdown(
                _kpi_card_html(
                    "rose",
                    "Total Quarantined",
                    f"{quarantine_data['total_quarantined']:,}",
                    "Malformed events isolated from Silver",
                ),
                unsafe_allow_html=True,
            )
            if breakdown:
                st.write("")
                st.caption("Leading Violation")
                st.code(f"{breakdown[0]['failure_reason']} ({breakdown[0]['count']} rows)")

    if recent:
        st.subheader("Recent Quarantined Records (Silver Layer)")
        rec_df = pd.DataFrame(recent)
        display_cols = [
            col
            for col in (
                "event_id",
                "event_type",
                "category",
                "price",
                "quantity",
                "failure_reason",
                "event_timestamp",
                "quarantined_at",
            )
            if col in rec_df.columns
        ]
        st.dataframe(rec_df[display_cols], width="stretch", hide_index=True)


def render_ai_copilot(api_base: str) -> None:
    """Render interactive AI Insights Copilot chat and SQL inspector."""
    if "copilot_messages" not in st.session_state:
        st.session_state.copilot_messages = []

    st.subheader("Ask PulseLake AI Insights Copilot")
    st.caption(
        "Ask natural language questions over live Gold & Quarantine Delta Lake tables "
        "powered by DuckDB read-only SQL."
    )

    preset_cols = st.columns(len(PRESET_QUESTIONS))
    selected_preset: str | None = None
    for idx, question in enumerate(PRESET_QUESTIONS):
        if preset_cols[idx].button(question, key=f"preset_{idx}", width="stretch"):
            selected_preset = question

    with st.form("copilot_query_form", clear_on_submit=True):
        custom_question = st.text_input(
            "Custom question",
            placeholder="e.g., Why did cart abandonment increase in Electronics?",
            label_visibility="collapsed",
        )
        submitted = st.form_submit_button("Ask Copilot", type="primary")

    active_question = selected_preset or (custom_question.strip() if submitted else "")
    if active_question:
        with st.spinner("Querying Delta Lake via DuckDB (waking API if cold)..."):
            try:
                answer = post_ai_question(api_base, active_question)
                st.session_state.copilot_messages.insert(0, answer)
            except httpx.TimeoutException:
                st.info(
                    "The API is still spinning up from a cold start. Please retry in a few "
                    "seconds.",
                    icon="⏳",
                )
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code in WAKING_HTTP_CODES:
                    st.info(
                        "PulseLake API is waking up on Render. Please retry shortly.",
                        icon="⏳",
                    )
                else:
                    st.error(f"AI Copilot returned HTTP {exc.response.status_code}.")
            except httpx.HTTPError as exc:
                st.error(f"AI Copilot request failed: {exc}")

    for idx, msg in enumerate(st.session_state.copilot_messages):
        with st.container(border=True):
            st.markdown(f"**Q:** {msg['question']}")
            st.markdown(msg["insight"])
            st.caption(
                f"Provider: `{msg['provider_used']}` | "
                f"Rows: `{msg['row_count']}` | "
                f"DuckDB latency: `{msg['execution_ms']} ms`"
            )
            with st.expander("View Generated DuckDB SQL", expanded=(idx == 0)):
                st.code(msg["sql"], language="sql")
            if msg["rows"]:
                st.dataframe(
                    pd.DataFrame(msg["rows"]),
                    width="stretch",
                    hide_index=True,
                )


def _run_with_optional_refresh(
    fn: Callable[[], None],
    auto_refresh: bool,
    refresh_sec: int,
) -> None:
    if auto_refresh:

        @st.fragment(run_every=refresh_sec)
        def _fragment_wrapper() -> None:
            fn()

        _fragment_wrapper()
    else:
        fn()


def main() -> None:
    """Streamlit application entrypoint."""
    st.set_page_config(
        page_title="PulseLake | Real-Time Lakehouse & AI Analytics",
        page_icon="⚡",
        layout="wide",
        initial_sidebar_state="expanded",
    )
    st.markdown(SAAS_CSS, unsafe_allow_html=True)

    default_api_url = resolve_api_base_url()

    with st.sidebar:
        st.markdown("### ⚡ PulseLake")
        st.caption("Real-Time E-Commerce Lakehouse")

        with st.expander("⚙️ Connection & Controls", expanded=False):
            api_base = st.text_input("FastAPI Endpoint", value=default_api_url)
            auto_refresh = st.toggle("Auto-refresh (5s)", value=True)
            refresh_sec = st.slider(
                "Refresh interval (sec)",
                min_value=2,
                max_value=30,
                value=DEFAULT_REFRESH_SEC,
                disabled=not auto_refresh,
            )
            lookback_minutes = st.slider(
                "Trend lookback (minutes)",
                min_value=5,
                max_value=60,
                value=15,
                step=5,
            )

        with st.spinner("Checking API health..."):
            health_data, health_status = fetch_json_status(api_base, "/health")

        if health_data and health_data.get("status") == "ok":
            st.markdown(
                '<span class="pill pill-live"><span class="pulse-dot"></span>API Connected</span>',
                unsafe_allow_html=True,
            )
            st.caption(
                f"Gold rows: {health_data.get('gold_rows', 0)} | "
                f"Quarantine: {health_data.get('quarantine_rows', 0)} | "
                f"RSS: {health_data.get('memory_rss_mb', 0)} MB"
            )
        elif health_status == "waking":
            st.markdown(
                '<span class="pill pill-waking"><span class="amber-dot"></span>Waking Up</span>',
                unsafe_allow_html=True,
            )
            st.caption("Render free tier is spinning up (up to 60s on first load).")
        else:
            st.markdown(
                '<span class="pill pill-offline"><span class="rose-dot"></span>Offline</span>',
                unsafe_allow_html=True,
            )
            st.caption("Check endpoint URL under Connection & Controls.")

    render_executive_header(health_data, health_status)

    def _kpis() -> None:
        overview, status = fetch_json_status(
            api_base,
            "/api/metrics/overview",
            {"minutes": lookback_minutes},
        )
        render_kpi_row(overview, api_base, status=status)

    _run_with_optional_refresh(_kpis, auto_refresh, refresh_sec)

    tab_live, tab_quality, tab_copilot = st.tabs(
        ["📈 Live Analytics", "🛡️ Data Quality & Quarantine", "🤖 AI Insights Copilot"]
    )

    with tab_live:

        def _live_charts() -> None:
            overview = fetch_json(
                api_base,
                "/api/metrics/overview",
                {"minutes": lookback_minutes},
            )
            categories_data = fetch_json(
                api_base,
                "/api/metrics/categories",
                {"minutes": lookback_minutes},
            )
            render_live_analytics(overview, categories_data)

        _run_with_optional_refresh(_live_charts, auto_refresh, refresh_sec)

    with tab_quality:

        def _quality_panel() -> None:
            quarantine_data = fetch_json(api_base, "/api/quality/quarantine", {"limit": 50})
            render_data_quality(quarantine_data)

        _run_with_optional_refresh(_quality_panel, auto_refresh, refresh_sec)

    with tab_copilot:
        render_ai_copilot(api_base)


if __name__ == "__main__":
    main()
