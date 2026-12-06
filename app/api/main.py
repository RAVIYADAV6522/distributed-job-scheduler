"""FastAPI application: `uvicorn app.api.main:app`."""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from typing import Any
from collections.abc import AsyncIterator, Awaitable, Callable

from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse

from app.api.routes import router
from app.config import Settings, get_settings
from app.db import Db, ensure_indexes, make_client, wait_for_db
from app.errors import install_error_handlers
from app.logging_setup import setup_logging


def create_app(settings: Settings | None = None, db: Db | None = None) -> FastAPI:
    settings = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        client: Any = None
        if db is None:
            setup_logging(os.environ.get("LOG_LEVEL", "INFO"))
            client = make_client(settings)
            await wait_for_db(client)
            app.state.db = client[settings.mongo_db]
            await ensure_indexes(app.state.db)
        try:
            yield
        finally:
            if client is not None:
                await client.close()

    app = FastAPI(title="Distributed Job Scheduler", version="1.0.0", lifespan=lifespan)
    if db is not None:
        app.state.db = db
    install_error_handlers(app)

    @app.middleware("http")
    async def limit_body(request: Request, call_next: Callable[[Request], Awaitable[Response]]) -> Response:
        length = request.headers.get("content-length")
        if length and length.isdigit() and int(length) > settings.max_body_bytes:
            return JSONResponse(
                status_code=413,
                content={"error": {"code": "payload_too_large", "message": "request body too large", "details": None}},
            )
        return await call_next(request)

    app.include_router(router)
    return app


app = create_app()
