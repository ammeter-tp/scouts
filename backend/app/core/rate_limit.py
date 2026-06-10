"""
Rate limiting via slowapi.

Key by authenticated user id when available, fallback to client IP.
"""
from slowapi import Limiter
from slowapi.util import get_remote_address


def _key_func(request) -> str:  # type: ignore[type-arg]
    """Use Bearer token sub (user_id) as key when present, else client IP."""
    auth: str = request.headers.get("Authorization", "")
    if auth.startswith("Bearer "):
        # Use the raw token as bucket key — no DB hit needed at limit layer
        return f"token:{auth[7:50]}"
    return get_remote_address(request)


limiter = Limiter(key_func=_key_func, default_limits=[])
