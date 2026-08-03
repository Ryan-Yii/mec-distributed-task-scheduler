"""FastAPI application factory and uniform public error mapping."""

from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from mec_scheduler import __version__
from mec_scheduler.api.routes import health, scheduler, stats, tasks, workers
from mec_scheduler.core.exceptions import SchedulerError
from mec_scheduler.core.logging import configure_logging


def _error_response(
    status_code: int, code: str, message: str, details: dict[str, object]
) -> JSONResponse:
    return JSONResponse(
        status_code=status_code,
        content={"error": {"code": code, "message": message, "details": details}},
    )


def create_app() -> FastAPI:
    """Create a documented versioned API without storing business state in globals."""
    configure_logging("api")
    app = FastAPI(title="MEC Distributed Task Scheduler", version=__version__)
    app.include_router(health.router)
    app.include_router(tasks.router, prefix="/api/v1")
    app.include_router(workers.router, prefix="/api/v1")
    app.include_router(stats.router, prefix="/api/v1")
    app.include_router(scheduler.router, prefix="/api/v1")

    @app.exception_handler(SchedulerError)
    async def scheduler_error_handler(_: Request, error: SchedulerError) -> JSONResponse:
        status_code = {
            "TASK_NOT_FOUND": 404,
            "IDEMPOTENCY_CONFLICT": 409,
            "STALE_EXECUTION": 409,
        }.get(error.code, 503)
        return _error_response(status_code, error.code, str(error), error.details)

    @app.exception_handler(RequestValidationError)
    async def validation_error_handler(_: Request, error: RequestValidationError) -> JSONResponse:
        return _error_response(
            422, "REQUEST_VALIDATION_ERROR", "Request validation failed", {"errors": error.errors()}
        )

    @app.exception_handler(HTTPException)
    async def http_error_handler(_: Request, error: HTTPException) -> JSONResponse:
        if isinstance(error.detail, dict) and {"code", "message"} <= error.detail.keys():
            return _error_response(
                error.status_code,
                str(error.detail["code"]),
                str(error.detail["message"]),
                dict(error.detail.get("details", {})),
            )
        return _error_response(error.status_code, "HTTP_ERROR", str(error.detail), {})

    @app.exception_handler(Exception)
    async def unhandled_error_handler(_: Request, error: Exception) -> JSONResponse:
        return _error_response(500, "INTERNAL_ERROR", "An unexpected server error occurred", {})

    return app


app = create_app()
