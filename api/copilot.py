"""AI Insights Copilot service for natural-language to DuckDB SQL analytics."""

from __future__ import annotations

import json
import logging
import re
from typing import Any

import httpx

from api.config import Settings
from api.database import LakehouseRepository, UnsafeSQLError, validate_readonly_sql
from api.schemas import AIAskResponse

logger = logging.getLogger("pulselake.api.copilot")


class AICopilotService:
    """Translates business questions into safe DuckDB SQL and summarizes insights."""

    def __init__(self, repo: LakehouseRepository, settings: Settings) -> None:
        self.repo = repo
        self.settings = settings

    def _resolve_provider(self) -> str:
        preferred = self.settings.ai_provider.strip().lower()
        if preferred == "openrouter" and self.settings.openrouter_api_key.strip():
            return "openrouter"
        if preferred == "gemini" and self.settings.gemini_api_key.strip():
            return "gemini"
        if preferred == "fallback":
            if self.settings.openrouter_api_key.strip():
                return "openrouter"
            if self.settings.gemini_api_key.strip():
                return "gemini"
        return "rule_based_fallback"

    @staticmethod
    def _format_schema_prompt(schemas: dict[str, list[dict[str, str]]]) -> str:
        lines: list[str] = []
        for table_name, cols in schemas.items():
            col_desc = ", ".join(f"{c['column']} ({c['type']})" for c in cols)
            lines.append(f"- {table_name}: {col_desc}")
        return "\n".join(lines)

    @staticmethod
    def _extract_json_payload(raw_text: str) -> dict[str, Any]:
        text = raw_text.strip()
        fence_match = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", text, flags=re.DOTALL)
        if fence_match:
            text = fence_match.group(1)
        return json.loads(text)

    def _call_openrouter(self, prompt: str) -> str:
        url = "https://openrouter.ai/api/v1/chat/completions"
        headers = {
            "Authorization": f"Bearer {self.settings.openrouter_api_key.strip()}",
            "Content-Type": "application/json",
        }
        payload = {
            "model": self.settings.openrouter_model,
            "messages": [{"role": "user", "content": prompt}],
            "temperature": 0.1,
        }
        with httpx.Client(timeout=self.settings.ai_timeout_sec) as client:
            resp = client.post(url, headers=headers, json=payload)
            resp.raise_for_status()
            data = resp.json()
        return str(data["choices"][0]["message"]["content"])

    def _call_gemini(self, prompt: str) -> str:
        model = self.settings.gemini_model.strip()
        key = self.settings.gemini_api_key.strip()
        url = (
            f"https://generativelanguage.googleapis.com/v1beta/models/"
            f"{model}:generateContent?key={key}"
        )
        payload = {
            "contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": {"temperature": 0.1},
        }
        with httpx.Client(timeout=self.settings.ai_timeout_sec) as client:
            resp = client.post(url, json=payload)
            resp.raise_for_status()
            data = resp.json()
        return str(data["candidates"][0]["content"]["parts"][0]["text"])

    def _generate_sql_via_llm(
        self,
        provider: str,
        question: str,
        schemas: dict[str, list[dict[str, str]]],
    ) -> tuple[str, str | None]:
        schema_str = self._format_schema_prompt(schemas)
        prompt = (
            "You are a senior e-commerce data analyst generating DuckDB SQL.\n"
            "Available tables:\n"
            f"{schema_str}\n\n"
            "Rules:\n"
            "1. Return ONLY valid JSON with keys 'sql' and 'insight_template'.\n"
            "2. 'sql' MUST be a single read-only SELECT or WITH query over "
            "gold_metrics and/or quarantine.\n"
            "3. Never use DDL, DML, file functions, or semicolons.\n"
            "4. Limit result rows to <= 25.\n\n"
            f"Question: {question}"
        )
        raw = (
            self._call_openrouter(prompt)
            if provider == "openrouter"
            else self._call_gemini(prompt)
        )
        parsed = self._extract_json_payload(raw)
        sql = validate_readonly_sql(str(parsed["sql"]))
        return sql, parsed.get("insight_template")

    def _summarize_via_llm(
        self,
        provider: str,
        question: str,
        sql: str,
        rows: list[dict[str, Any]],
    ) -> str:
        sample = json.dumps(rows[:15], default=str)
        prompt = (
            "Give a concise 2-3 sentence executive e-commerce insight answering the "
            "user's question strictly using the query results below. Never invent numbers.\n\n"
            f"Question: {question}\n"
            f"SQL: {sql}\n"
            f"Rows: {sample}"
        )
        return (
            self._call_openrouter(prompt)
            if provider == "openrouter"
            else self._call_gemini(prompt)
        ).strip()

    @staticmethod
    def _rule_based_sql(question: str) -> tuple[str, str]:
        q = question.lower()

        if any(tok in q for tok in ("quarantine", "bad", "invalid", "quality", "corrupt", "dirty")):
            return (
                "quarantine",
                """
SELECT
    COALESCE(failure_reason, 'unknown') AS failure_reason,
    COUNT(*) AS record_count,
    ROUND(AVG(price), 2) AS avg_price,
    MAX(quarantined_at) AS latest_quarantined_at
FROM quarantine
GROUP BY failure_reason
ORDER BY record_count DESC
LIMIT 20
                """.strip(),
            )

        if any(tok in q for tok in ("abandon", "cart", "drop")):
            return (
                "abandonment",
                """
SELECT
    category,
    SUM(add_to_carts) AS add_to_carts,
    SUM(cart_abandonments) AS cart_abandonments,
    ROUND(
        CASE WHEN SUM(add_to_carts) > 0
             THEN LEAST((SUM(cart_abandonments) * 100.0) / SUM(add_to_carts), 100.0)
             ELSE 0.0 END,
        2
    ) AS abandonment_rate_pct,
    SUM(payment_failures) AS payment_failures,
    ROUND(SUM(revenue), 2) AS revenue
FROM gold_metrics
GROUP BY category
ORDER BY abandonment_rate_pct DESC, cart_abandonments DESC
LIMIT 15
                """.strip(),
            )

        if any(tok in q for tok in ("payment", "fail", "spike", "error", "checkout")):
            return (
                "payment_spikes",
                """
SELECT
    window_start,
    category,
    purchases,
    payment_failures,
    payment_failure_rate,
    payment_failure_spike,
    ROUND(revenue, 2) AS revenue
FROM gold_metrics
ORDER BY payment_failure_rate DESC, payment_failures DESC, window_start DESC
LIMIT 15
                """.strip(),
            )

        if any(tok in q for tok in ("categor", "top", "best", "product", "selling")):
            return (
                "categories",
                """
SELECT
    category,
    ROUND(SUM(revenue), 2) AS total_revenue,
    SUM(purchases) AS orders,
    SUM(page_views) AS page_views,
    ROUND(
        CASE WHEN SUM(page_views) > 0
             THEN (SUM(purchases) * 100.0) / SUM(page_views)
             ELSE 0.0 END,
        2
    ) AS conversion_rate_pct
FROM gold_metrics
GROUP BY category
ORDER BY total_revenue DESC, orders DESC
LIMIT 10
                """.strip(),
            )

        if any(tok in q for tok in ("revenue", "drop", "trend", "last", "minute", "time", "why")):
            return (
                "revenue_trend",
                """
SELECT
    window_start,
    window_end,
    ROUND(SUM(revenue), 2) AS revenue,
    SUM(purchases) AS orders,
    SUM(page_views) AS page_views,
    SUM(cart_abandonments) AS cart_abandonments,
    SUM(payment_failures) AS payment_failures,
    BOOL_OR(payment_failure_spike) AS had_payment_spike
FROM gold_metrics
GROUP BY window_start, window_end
ORDER BY window_start DESC
LIMIT 15
                """.strip(),
            )

        return (
            "overview",
            """
SELECT
    category,
    ROUND(SUM(revenue), 2) AS revenue,
    SUM(purchases) AS orders,
    SUM(page_views) AS page_views,
    SUM(add_to_carts) AS add_to_carts,
    SUM(cart_abandonments) AS cart_abandonments,
    SUM(payment_failures) AS payment_failures
FROM gold_metrics
GROUP BY category
ORDER BY revenue DESC
LIMIT 10
            """.strip(),
        )

    @staticmethod
    def _rule_based_insight(intent: str, rows: list[dict[str, Any]]) -> str:
        if not rows:
            return (
                "No records are available in the matching Delta Lake table yet. "
                "Start the producer and PySpark Medallion pipeline to populate Gold and "
                "Quarantine metrics."
            )

        top = rows[0]
        if intent == "quarantine":
            total = sum(int(r.get("record_count", 0)) for r in rows)
            return (
                f"Silver data quality validation quarantined {total} invalid records across "
                f"{len(rows)} failure rule(s). The leading cause is '{top['failure_reason']}' "
                f"with {top['record_count']} affected events."
            )

        if intent == "abandonment":
            total_abandoned = sum(int(r.get("cart_abandonments", 0)) for r in rows)
            total_failures = sum(int(r.get("payment_failures", 0)) for r in rows)
            return (
                f"Highest cart abandonment is in '{top['category']}' at "
                f"{top['abandonment_rate_pct']}% ({top['cart_abandonments']} abandoned carts). "
                f"Across all categories, {total_abandoned} carts were abandoned alongside "
                f"{total_failures} payment failures."
            )

        if intent == "payment_spikes":
            spike_count = sum(1 for r in rows if r.get("payment_failure_spike"))
            return (
                f"Peak payment failure rate reached {top['payment_failure_rate']}% in "
                f"'{top['category']}' ({top['payment_failures']} failed vs "
                f"{top['purchases']} successful orders). "
                f"Detected {spike_count} flagged payment-failure spike window(s) in top results."
            )

        if intent == "categories":
            total_rev = round(sum(float(r.get("total_revenue", 0.0)) for r in rows), 2)
            return (
                f"'{top['category']}' leads category performance with ${top['total_revenue']:,.2f} "
                f"across {top['orders']} orders ({top['conversion_rate_pct']}% conversion). "
                f"Combined revenue across these {len(rows)} categories is ${total_rev:,.2f}."
            )

        if intent == "revenue_trend":
            latest_rev = float(top.get("revenue", 0.0))
            latest_orders = int(top.get("orders", 0))
            spikes = sum(1 for r in rows if r.get("had_payment_spike"))
            if len(rows) > 1:
                prev_rev = float(rows[1].get("revenue", 0.0))
                delta = round(latest_rev - prev_rev, 2)
                direction = "rose" if delta >= 0 else "dropped"
                return (
                    f"In the latest 1-minute window, revenue {direction} by "
                    f"${abs(delta):,.2f} to ${latest_rev:,.2f} ({latest_orders} orders), "
                    f"with {top.get('cart_abandonments', 0)} cart abandonments and "
                    f"{top.get('payment_failures', 0)} payment failures "
                    f"({spikes} spike window(s) in recent history)."
                )
            return (
                f"The latest 1-minute window generated ${latest_rev:,.2f} across "
                f"{latest_orders} orders with {top.get('cart_abandonments', 0)} cart abandonments "
                f"and {top.get('payment_failures', 0)} payment failures."
            )

        total_rev = round(sum(float(r.get("revenue", 0.0)) for r in rows), 2)
        total_orders = sum(int(r.get("orders", 0)) for r in rows)
        return (
            f"Across {len(rows)} categories, PulseLake recorded ${total_rev:,.2f} in revenue "
            f"from {total_orders} completed orders. '{top['category']}' is currently the top "
            f"revenue driver at ${float(top.get('revenue', 0.0)):,.2f}."
        )

    def ask(self, question: str) -> AIAskResponse:
        """Answer a natural language analytics question using LLM or rule-based SQL."""
        schemas = self.repo.get_table_schemas()
        provider = self._resolve_provider()

        if provider in {"openrouter", "gemini"}:
            try:
                sql, _ = self._generate_sql_via_llm(provider, question, schemas)
                columns, rows, exec_ms = self.repo.execute_readonly_sql(sql)
                insight = self._summarize_via_llm(provider, question, sql, rows)
                return AIAskResponse(
                    question=question,
                    sql=sql,
                    columns=columns,
                    rows=rows,
                    row_count=len(rows),
                    insight=insight,
                    provider_used=provider,
                    execution_ms=exec_ms,
                )
            except (UnsafeSQLError, httpx.HTTPError, KeyError, ValueError, TypeError) as exc:
                logger.warning(
                    "LLM Copilot path failed (%s), switching to rule-based fallback.",
                    exc,
                )

        intent, fallback_sql = self._rule_based_sql(question)
        columns, rows, exec_ms = self.repo.execute_readonly_sql(fallback_sql)
        insight = self._rule_based_insight(intent, rows)
        return AIAskResponse(
            question=question,
            sql=fallback_sql,
            columns=columns,
            rows=rows,
            row_count=len(rows),
            insight=insight,
            provider_used="rule_based_fallback",
            execution_ms=exec_ms,
        )
