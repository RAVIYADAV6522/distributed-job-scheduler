"""API keys are stored as SHA-256 hashes. Keys are long random tokens (not
user-chosen passwords), so a fast hash is enough and lets us look tenants up
by an indexed hash in O(log T) instead of checking bcrypt against every row."""

from __future__ import annotations

import hashlib
import hmac


def hash_api_key(key: str) -> str:
    return hashlib.sha256(key.encode("utf-8")).hexdigest()


def same_hash(a: str, b: str) -> bool:
    return hmac.compare_digest(a, b)
