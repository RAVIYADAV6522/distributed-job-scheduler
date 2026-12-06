from __future__ import annotations

from typing import Annotated, Any

from fastapi import Depends, Header, Request

from app.db import Db
from app.errors import ApiError
from app.security import hash_api_key


def get_db(request: Request) -> Db:
    db: Db = request.app.state.db
    return db


async def current_tenant(
    db: Annotated[Db, Depends(get_db)],
    x_api_key: Annotated[str | None, Header(alias="X-API-Key")] = None,
) -> dict[str, Any]:
    if not x_api_key:
        raise ApiError(401, "unauthorized", "missing X-API-Key header")
    tenant = await db.tenants.find_one({"key_hash": hash_api_key(x_api_key)}, {"weight": 1, "name": 1})
    if tenant is None:
        raise ApiError(401, "unauthorized", "invalid API key")
    return tenant


DbDep = Annotated[Db, Depends(get_db)]
TenantDep = Annotated[dict[str, Any], Depends(current_tenant)]
