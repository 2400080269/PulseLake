"""FastAPI serving layer for PulseLake real-time Delta Lake & AI Copilot analytics."""

from __future__ import annotations

from typing import Annotated

from fastapi import Depends, FastAPI, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import RedirectResponse

from api.config import Settings, get_settings
from api.copilot import AICopilotService
from api.database import LakehouseRepository
from api.schemas import (
    AIAskRequest,
    AIAskResponse,
    CategoriesResponse,
    HealthResponse,
    OverviewMetricsResponse,
    QuarantineResponse,
)


def get_app_settings(request: Request) -> Settings:
    """Resolve app-scoped settings (supporting isolated test/benchmark instances)."""
    app_settings = getattr(request.app.state, "settings", None)
    return app_settings if isinstance(app_settings, Settings) else get_settings()


def get_repository(
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> LakehouseRepository:
    """Provide a LakehouseRepository bound to configured Delta Lake path."""
    return LakehouseRepository(
        delta_base_path=settings.delta_base_path,
        settings=settings,
    )


def get_copilot(
    repo: Annotated[LakehouseRepository, Depends(get_repository)],
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> AICopilotService:
    """Provide an AICopilotService instance."""
    return AICopilotService(repo=repo, settings=settings)


def create_app(settings: Settings | None = None) -> FastAPI:
    """Create and configure the FastAPI application."""
    cfg = settings or get_settings()
    app = FastAPI(
        title="PulseLake Analytics & AI Copilot API",
        version="0.1.0",
        description=(
            "Real-time e-commerce lakehouse metrics backed by Delta Lake, DuckDB, "
            "and an AI Insights Copilot."
        ),
    )
    app.state.settings = cfg

    origins = cfg.cors_origin_list()
    app.add_middleware(
        CORSMiddleware,
        allow_origins=origins,
        allow_credentials=(origins != ["*"]),
        allow_methods=["GET", "POST", "OPTIONS"],
        allow_headers=["*"],
    )

    @app.get("/", include_in_schema=False)
    def root() -> RedirectResponse:
        return RedirectResponse(url="/docs")

    @app.get("/health", response_model=HealthResponse, tags=["Health"])
    def health(
        repo: Annotated[LakehouseRepository, Depends(get_repository)],
        settings: Annotated[Settings, Depends(get_app_settings)],
    ) -> HealthResponse:
        return repo.get_health(environment=settings.env)

    @app.get(
        "/api/metrics/overview",
        response_model=OverviewMetricsResponse,
        tags=["Metrics"],
    )
    def metrics_overview(
        repo: Annotated[LakehouseRepository, Depends(get_repository)],
        minutes: Annotated[int | None, Query(ge=1, le=1440)] = None,
    ) -> OverviewMetricsResponse:
        return repo.get_overview(minutes=minutes)

    @app.get(
        "/api/metrics/categories",
        response_model=CategoriesResponse,
        tags=["Metrics"],
    )
    def metrics_categories(
        repo: Annotated[LakehouseRepository, Depends(get_repository)],
        minutes: Annotated[int, Query(ge=1, le=1440)] = 15,
    ) -> CategoriesResponse:
        return repo.get_categories(minutes=minutes)

    @app.get(
        "/api/quality/quarantine",
        response_model=QuarantineResponse,
        tags=["Data Quality"],
    )
    def quality_quarantine(
        repo: Annotated[LakehouseRepository, Depends(get_repository)],
        limit: Annotated[int, Query(ge=1, le=500)] = 50,
    ) -> QuarantineResponse:
        return repo.get_quarantine(limit=limit)

    @app.post("/api/ai/ask", response_model=AIAskResponse, tags=["AI Copilot"])
    def ai_ask(
        payload: AIAskRequest,
        copilot: Annotated[AICopilotService, Depends(get_copilot)],
    ) -> AIAskResponse:
        return copilot.ask(payload.question)

    return app


app = create_app()
