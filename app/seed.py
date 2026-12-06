"""Seed demo tenants: `python -m app.seed`. Idempotent (upsert by tenant id).

SEED_TENANTS="alpha:1:<key>,beta:1:<key>,gamma:3:<key>"  (name:weight:api_key)
Only the SHA-256 of each key is stored.
"""

from __future__ import annotations

import asyncio
import os

from app.config import get_settings
from app.db import Db, ensure_indexes, make_client, wait_for_db
from app.security import hash_api_key


def parse_tenants(spec: str) -> list[tuple[str, float, str]]:
    out = []
    for item in filter(None, (s.strip() for s in spec.split(","))):
        name, weight, key = item.split(":", 2)
        if float(weight) <= 0:
            raise ValueError(f"weight for {name} must be > 0")
        out.append((name, float(weight), key))
    return out


async def seed_tenants(db: Db, tenants: list[tuple[str, float, str]]) -> None:
    for name, weight, key in tenants:
        await db.tenants.update_one(
            {"_id": name},
            {"$set": {"name": name, "weight": weight, "key_hash": hash_api_key(key)}, "$setOnInsert": {"vtime": 0.0}},
            upsert=True,
        )


async def main() -> None:
    settings = get_settings()
    spec = os.environ.get("SEED_TENANTS", "")
    if not spec:
        raise SystemExit("SEED_TENANTS is empty; see .env.example")
    client = make_client(settings)
    await wait_for_db(client)
    db = client[settings.mongo_db]
    await ensure_indexes(db)
    tenants = parse_tenants(spec)
    await seed_tenants(db, tenants)
    print(f"seeded {len(tenants)} tenants: {', '.join(f'{n} (weight {w:g})' for n, w, _ in tenants)}")
    await client.close()


if __name__ == "__main__":
    asyncio.run(main())
