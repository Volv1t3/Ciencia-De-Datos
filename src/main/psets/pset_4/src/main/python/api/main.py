from pathlib import Path
import asyncio
import os
from contextlib import asynccontextmanager, suppress
from fastapi import FastAPI
from api.endpoints import prediction, status
from api.metrics.http import medir_solicitud, metrics
from api.middleware.correlation import correlate_request
from api.services.registry import Registry
from api.audit.transaction_log import TransactionLog
from operational.logging import configure_logging


def create_app(loader=None, outbox=None, fallback=None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app):
        logger = configure_logging("api", os.getenv("API_LOG_DIR", "/tmp/pset4-logs/api"))
        if loader is None:
            from api.services.loader import Loader
            actual_loader = Loader()
        else:
            actual_loader = loader
        registry = Registry(actual_loader)
        app.state.registry = registry
        app.state.outbox = outbox or TransactionLog(os.getenv("TRANSACTIONS_DIR", "/tmp/pset4-transactions"))
        app.state.force_fallback = os.getenv("FORCE_FALLBACK", "false").lower() == "true"
        if fallback is None:
            from api.services.fallback import load_fallback
            exported = os.getenv("FALLBACK_EXPORTED_DIR")
            directory = exported if exported and (Path(exported) / "fallback.json").is_file() else os.getenv("FALLBACK_MODEL_DIR")
            app.state.fallback = load_fallback(directory)
        else:
            app.state.fallback = fallback
        await asyncio.to_thread(registry.refresh)

        async def reload():
            while True:
                await asyncio.sleep(max(1, float(os.getenv("MODEL_REFRESH_SECONDS", "60"))))
                await asyncio.to_thread(registry.refresh)

        task = asyncio.create_task(reload())
        logger.info("api_started")
        try:
            yield
        finally:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
            logger.info("api_stopped")

    app = FastAPI(title="SSD failure prediction", version="0.3.0", lifespan=lifespan)
    app.middleware("http")(medir_solicitud)
    app.middleware("http")(correlate_request)
    app.include_router(status.router)
    app.include_router(prediction.router)
    app.add_api_route("/metrics", metrics, include_in_schema=False)
    return app

app = create_app()
