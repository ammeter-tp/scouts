import logging

import redis as redis_client
from fastapi import Depends, FastAPI
from fastapi.middleware.cors import CORSMiddleware
from slowapi import _rate_limit_exceeded_handler
from slowapi.errors import RateLimitExceeded
from slowapi.middleware import SlowAPIMiddleware

from app.api import analysis, auth, companies, discovery, enrichment, export, lists, search, search_v2
from app.discovery.datasets import router as datasets_router
from app.api.deps import current_user
from app.core.config import settings
from app.core.errors import register_exception_handlers
from app.core.logging import setup_logging
from app.core.rate_limit import limiter
from app.db.session import check_db_connection
from app.models.user import User

setup_logging(level="DEBUG" if settings.DEBUG else "INFO")
logger = logging.getLogger(__name__)

app = FastAPI(
    title="Scouts API",
    version="0.1.0",
    docs_url="/docs",
    redoc_url="/redoc",
)

# ── Rate limiting ─────────────────────────────────────────────────
app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)
app.add_middleware(SlowAPIMiddleware)

# ── CORS ──────────────────────────────────────────────────────────
app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:3000",
        "http://127.0.0.1:3000",
        # add production frontend origin here
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# ── Global exception handlers ────────────────────────────────────
register_exception_handlers(app)

# ── Routers ───────────────────────────────────────────────────────
app.include_router(auth.router)
app.include_router(companies.router)
app.include_router(analysis.router)
app.include_router(enrichment.router)
app.include_router(export.router)
app.include_router(lists.router)
app.include_router(search.router)
app.include_router(search_v2.router)
app.include_router(discovery.router)
app.include_router(datasets_router.router)


# ── Startup ───────────────────────────────────────────────────────
@app.on_event("startup")
def startup_sync_discovery_sources() -> None:
    """Sync adapter registry to discovery_sources table on every startup."""
    try:
        from app.db.session import SessionLocal
        from app.discovery.services.discovery_service import DiscoveryService
        db = SessionLocal()
        try:
            DiscoveryService().sync_sources_to_db(db)
            logger.info("Discovery sources synced to DB on startup")
        finally:
            db.close()
    except Exception as e:
        logger.warning("Failed to sync discovery sources on startup: %s", e)


# ── Health ────────────────────────────────────────────────────────
@app.get("/health", tags=["system"])
def health() -> dict:
    db_ok = check_db_connection()

    try:
        r = redis_client.from_url(settings.REDIS_URL, socket_connect_timeout=2)
        r.ping()
        redis_ok = True
    except Exception:
        redis_ok = False

    overall = "ok" if db_ok and redis_ok else "degraded"
    logger.debug("health check: db=%s redis=%s", db_ok, redis_ok)

    return {
        "status": overall,
        "database": "ok" if db_ok else "unavailable",
        "redis": "ok" if redis_ok else "unavailable",
    }


# ── Current user ──────────────────────────────────────────────────
@app.get("/users/me", tags=["auth"])
def me(user: User = Depends(current_user)) -> dict:
    return {"id": user.id, "email": user.email, "created_at": user.created_at}
