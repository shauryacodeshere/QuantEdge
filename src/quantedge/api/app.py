"""FastAPI factory for loopback-only synthetic research inspection."""

from collections.abc import Awaitable, Callable, Mapping
from datetime import datetime
from ipaddress import ip_address
from pathlib import Path
from typing import Annotated
from urllib.parse import urlsplit

from fastapi import FastAPI, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from starlette.exceptions import HTTPException

from quantedge.api.admission import DEFAULT_MAX_CONCURRENT_HEAVY_OPS, HeavyOpLimiter
from quantedge.api.data_routes import install_data_routes
from quantedge.api.research_routes import install_research_routes
from quantedge.api.services import (
    MAX_OFFSET,
    MAX_PAGE_SIZE,
    AlertPage,
    MonitoringStatus,
    ReadOnlyServices,
    SourceError,
    SystemStatus,
    utc_now,
    validate_research_settings,
)
from quantedge.core.config import AppSettings
from quantedge.monitoring.alerts import AlertEvent, Incident


def _loopback(host: str) -> bool:
    try:
        return ip_address(host).is_loopback
    except ValueError:
        return False


def _local_authority(value: str) -> bool:
    if not value.isascii() or any(character.isspace() for character in value):
        return False
    try:
        url = urlsplit(f"//{value}")
        return (
            url.hostname is not None
            and (url.hostname == "localhost" or _loopback(url.hostname))
            and url.username is None
            and not (url.path or url.query or url.fragment)
            and (url.port is None or url.port > 0)
        )
    except ValueError:
        return False


def _error(status: int, code: str, *, headers: Mapping[str, str] | None = None) -> JSONResponse:
    return JSONResponse(status_code=status, content={"error": code}, headers=headers)


def create_app(
    settings: AppSettings,
    *,
    alert_store: Path | None = None,
    experiment_registry: Path | None = None,
    model_registry: Path | None = None,
    max_concurrent_heavy_ops: int = DEFAULT_MAX_CONCURRENT_HEAVY_OPS,
    clock: Callable[[], datetime] = utc_now,
) -> FastAPI:
    """Assemble local read services without starting a server or opening any store."""
    validate_research_settings(settings)
    limiter = HeavyOpLimiter(max_concurrent_heavy_ops)
    service = ReadOnlyServices(settings.environment, alert_store)
    app = FastAPI(
        title="QuantEdge local research API",
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
        redirect_slashes=False,
    )

    @app.middleware("http")
    async def loopback_only(
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
    ) -> Response:
        hosts = request.headers.getlist("host")
        origins = request.headers.getlist("origin")
        fetch_sites = request.headers.getlist("sec-fetch-site")
        bad_fetch_site = any(
            site.strip().lower() not in {"same-origin", "none"} for site in fetch_sites
        )
        if (
            request.client is None
            or not _loopback(request.client.host)
            or len(hosts) != 1
            or not _local_authority(hosts[0])
            or (origins and origins != [f"http://{hosts[0]}"])
            or bad_fetch_site
        ):
            response: Response = _error(403, "local_access_required")
        else:
            try:
                response = await call_next(request)
            except Exception:
                # Upstream bodies, file paths and validation inputs never cross the API boundary.
                response = _error(500, "internal_error")
        response.headers["Cache-Control"] = "no-store"
        return response

    @app.exception_handler(SourceError)
    async def source_error(_: Request, exc: SourceError) -> JSONResponse:
        return _error(503, exc.code.value)

    @app.exception_handler(RequestValidationError)
    async def invalid_request(_: Request, exc: RequestValidationError) -> JSONResponse:
        return _error(422, "invalid_request")

    @app.exception_handler(HTTPException)
    async def http_error(_: Request, exc: HTTPException) -> JSONResponse:
        codes = {404: "not_found", 405: "method_not_allowed"}
        return _error(
            exc.status_code, codes.get(exc.status_code, "request_failed"), headers=exc.headers
        )

    @app.get("/api/v1/system/status")
    def system() -> SystemStatus:
        return service.system(clock())

    @app.get("/api/v1/monitoring/status")
    def monitoring() -> MonitoringStatus:
        return service.monitoring(clock())

    @app.get("/api/v1/monitoring/alerts/active")
    def active(
        limit: Annotated[int, Query(ge=1, le=MAX_PAGE_SIZE)] = 50,
        offset: Annotated[int, Query(ge=0, le=MAX_OFFSET)] = 0,
    ) -> AlertPage[Incident]:
        return service.active(clock(), limit=limit, offset=offset)

    @app.get("/api/v1/monitoring/alerts/history")
    def history(
        limit: Annotated[int, Query(ge=1, le=MAX_PAGE_SIZE)] = 50,
        offset: Annotated[int, Query(ge=0, le=MAX_OFFSET)] = 0,
    ) -> AlertPage[AlertEvent]:
        return service.history(clock(), limit=limit, offset=offset)

    install_data_routes(app, settings, clock, limiter=limiter)
    install_research_routes(
        app,
        settings,
        clock,
        experiment_registry=experiment_registry,
        model_registry=model_registry,
        limiter=limiter,
    )
    return app
