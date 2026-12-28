"""PulseLake dark-mode real-time executive analytics and AI Copilot dashboard."""

from __future__ import annotations

import os
from collections.abc import Callable
from typing import Any

import httpx
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

DEFAULT_API_BASE_URL = os.getenv("API_BASE_URL", "http://localhost:8000")
DEFAULT_REFRESH_SEC = int(os.getenv("DASHBOARD_REFRESH_SEC", "5"))

PRESET_QUESTIONS: tuple[str, ...] = (
    "Why did cart abandonment spike?",
    "Top performing category right now?",
    "What bad records are in quarantine?",
    "Why did revenue drop in the last 5 minutes?",
)

DARK_CSS = """
<style>
    .stApp {
        background-color: #0B1120;
        color: #F8FAFC;
    }
    div[data-testid="stMetric"] {
        background: linear-gradient(145deg, #111827, #1E293B);
        border: 1px solid #334155;
        border-radius: 12px;
        padding: 14px 16px;
        box-shadow: 0 4px 16px rgba(0, 0, 0, 0.25);
    }
    div[data-testid="stMetric"] label {
        color: #94A3B8 !important;
        font-size: 0.85rem !important;
        font-weight: 600 !important;
    }
    .status-pill {
        display: inline-block;
        padding: 4px 12px;
        border-radius: 999px;
        font-size: 0.8rem;
        font-weight: 600;
        margin-bottom: 8px;
    }
    .status-online {
        background-color: rgba(16, 185, 129, 0.18);
        color: #34D399;
        border: 1px solid rgba(52, 211, 153, 0.4);
    }
    .status-offline {
        background-color: rgba(239, 68, 68, 0.18);
        color: #F87171;
        border: 1px solid rgba(248, 113, 113, 0.4);
    }
</style>
"""


def fetch_json(
    api_base: str,
    endpoint: str,
    params: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    """GET JSON payload from FastAPI backend, returning None if unreachable."""
    url = f"{api_base.rstrip('/')}{endpoint}"
    try:
        with httpx.Client(timeout=5.0) as client:
            resp = client.get(url, params=params)
            resp.raise_for_status()
            return resp.json()
    except httpx.HTTPError:
        return None


def post_ai_question(api_base: str, question: str) -> dict[str, Any]:
    """Send a natural language question to the FastAPI AI Copilot endpoint."""
    url = f"{api_base.rstrip('/')}/api/ai/ask"
    with httpx.Client(timeout=30.0) as client:
        resp = client.post(url, json={"question": question})
        resp.raise_for_status()
        return resp.json()


def _style_plotly(fig: go.Figure, title: str) -> go.Figure:
    fig.update_layout(
        title=title,
        template="plotly_dark",
        paper_bgcolor="rgba(17, 24, 39, 0.75)",
        plot_bgcolor="rgba(17, 24, 39, 0.4)",
        font={"color": "#E2E8F0"},
        margin={"l": 20, "r": 20, "t": 45, "b": 20},
    )
    return fig


def render_kpi_row(overview: dict[str, Any] | None, api_base: str) -> None:
    """Render top-level executive KPI cards."""
    if overview is None:
        st.error(
            f"Cannot reach FastAPI backend at `{api_base}`. "
            "Start it with `uvicorn api.main:app --port 8000` or `.\\run.ps1 api`."
        )
        return

    cols = st.columns(5)
    cols[0].metric("Live Revenue", f"${overview['live_revenue']:,.2f}")
    cols[1].metric("Orders / min", f"{overview['orders_per_min']:.2f}")
    cols[2].metric("Conversion Rate", f"{overview['conversion_rate']:.2f}%")
    cols[3].metric("Cart Abandonment", f"{overview['cart_abandonment_rate']:.2f}%")
    cols[4].metric("Quarantined Records", f"{overview['quarantined_records']:,}")

    if overview.get("payment_failure_spikes", 0) > 0:
        st.warning(
            f"Payment Failure Spike Detected in {overview['payment_failure_spikes']} "
            f"window(s) — overall failure rate: {overview['payment_failure_rate']:.2f}%.",
            icon="⚠️",
        )


def render_live_analytics(
    overview: dict[str, Any] | None,
    categories_data: dict[str, Any] | None,
) -> None:
    """Render live revenue trend, top categories, and conversion funnel charts."""
    if overview is None or categories_data is None:
        st.info("Waiting for FastAPI backend connection...")
        return

    if not categories_data.get("has_data"):
        st.info(
            "Waiting for Gold Delta metrics. Start the producer and Spark Medallion jobs "
            "(or run `python -m producer.event_generator --local-file` + Spark `--once`)."
        )
        return

    trend = categories_data.get("revenue_trend", [])
    categories = categories_data.get("categories", [])

    col_left, col_right = st.columns((3, 2))
    with col_left:
        trend_df = pd.DataFrame(trend)
        fig_rev = px.line(
            trend_df,
            x="window_start",
            y="revenue",
            markers=True,
            color_discrete_sequence=["#38BDF8"],
        )
        fig_rev.update_traces(fill="tozeroy", fillcolor="rgba(56, 189, 248, 0.14)")
        st.plotly_chart(
            _style_plotly(fig_rev, "Revenue Over Time (1-Min Windows)"),
            use_container_width=True,
        )

    with col_right:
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
                marker={"color": ["#38BDF8", "#6366F1", "#A855F7", "#10B981"]},
            )
        )
        st.plotly_chart(
            _style_plotly(fig_funnel, "E-Commerce Conversion Funnel"),
            use_container_width=True,
        )

    if categories:
        cat_df = pd.DataFrame(categories)
        fig_cat = px.bar(
            cat_df,
            x="category",
            y="revenue",
            color="conversion_rate",
            text="purchases",
            color_continuous_scale="Tealgrn",
        )
        fig_cat.update_traces(texttemplate="%{text} orders", textposition="outside")
        st.plotly_chart(
            _style_plotly(fig_cat, "Top Categories by Revenue"),
            use_container_width=True,
        )


def render_data_quality(quarantine_data: dict[str, Any] | None) -> None:
    """Render Silver Quarantine failure breakdown and recent invalid records table."""
    if quarantine_data is None:
        st.info("Waiting for FastAPI backend connection...")
        return

    if not quarantine_data.get("has_data"):
        st.success("Zero quarantined records recorded so far.")
        return

    breakdown = quarantine_data.get("failure_breakdown", [])
    recent = quarantine_data.get("recent_records", [])

    col_chart, col_stats = st.columns((2, 1))
    with col_chart:
        bdf = pd.DataFrame(breakdown)
        fig_q = px.bar(
            bdf,
            x="failure_reason",
            y="count",
            color="count",
            color_continuous_scale="Reds",
        )
        st.plotly_chart(
            _style_plotly(fig_q, "Quarantined Records by Failure Reason"),
            use_container_width=True,
        )

    with col_stats:
        st.metric("Total Quarantined", f"{quarantine_data['total_quarantined']:,}")
        if breakdown:
            st.write("**Top Violation:**")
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
        st.dataframe(rec_df[display_cols], use_container_width=True, hide_index=True)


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
        if preset_cols[idx].button(question, key=f"preset_{idx}", use_container_width=True):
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
        with st.spinner("Querying Delta Lake via DuckDB..."):
            try:
                answer = post_ai_question(api_base, active_question)
                st.session_state.copilot_messages.insert(0, answer)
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
                    use_container_width=True,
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
    st.markdown(DARK_CSS, unsafe_allow_html=True)

    with st.sidebar:
        st.title("⚡ PulseLake")
        st.caption("Real-Time E-Commerce Lakehouse")

        api_base = st.text_input("FastAPI Endpoint", value=DEFAULT_API_BASE_URL)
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

        health_data = fetch_json(api_base, "/health")
        if health_data and health_data.get("status") == "ok":
            st.markdown(
                '<span class="status-pill status-online">● API Connected</span>',
                unsafe_allow_html=True,
            )
            st.caption(
                f"Gold rows: {health_data.get('gold_rows', 0)} | "
                f"Quarantine rows: {health_data.get('quarantine_rows', 0)}"
            )
        else:
            st.markdown(
                '<span class="status-pill status-offline">● API Offline</span>',
                unsafe_allow_html=True,
            )
            st.caption("Start FastAPI with `.\\run.ps1 api`.")

    st.title("PulseLake Executive Analytics")

    def _kpis() -> None:
        overview = fetch_json(api_base, "/api/metrics/overview", {"minutes": lookback_minutes})
        render_kpi_row(overview, api_base)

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
