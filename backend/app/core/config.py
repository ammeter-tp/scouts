from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    # Database
    DATABASE_URL: str

    # Redis
    REDIS_URL: str = "redis://redis:6379/0"

    # JWT
    SECRET_KEY: str = "change-me-in-production"
    ACCESS_TOKEN_EXPIRE_MINUTES: int = 30
    REFRESH_TOKEN_EXPIRE_DAYS: int = 7

    # App
    APP_ENV: str = "development"
    DEBUG: bool = True

    # Ollama
    OLLAMA_URL: str = "http://ollama:11434"
    OLLAMA_MODEL: str = "tinyllama"

    # Fetch Layer — raw artifact storage
    # Override with an absolute path or a volume-mounted path in production.
    # S3: replace LocalFilesystemStorage with S3Storage in app/discovery/fetch/storage.py
    RAW_ARTIFACTS_PATH: str = "./raw_artifacts"

    # ── Anti-Ban Foundation — fetch policies ──────────────────────────────────
    # Global defaults; individual source adapters can override via RatePolicyHint.

    # Rate limiting (requests per window)
    FETCH_DEFAULT_RPM: int = 10      # requests per minute per domain
    FETCH_DEFAULT_RPH: int = 200     # requests per hour per domain

    # Cooldown durations (seconds)
    FETCH_BLOCK_COOLDOWN_SECONDS: int = 300     # 5 min on 403/body-block
    FETCH_RL_COOLDOWN_SECONDS: int = 90         # 90 s on 429
    FETCH_TIMEOUT_COOLDOWN_SECONDS: int = 120   # 2 min on repeated timeouts

    # Retry / backoff
    FETCH_BACKOFF_BASE_SECONDS: int = 30
    FETCH_MAX_RETRIES: int = 3

    # Header profile (None = random rotation)
    # One of: desktop_chrome, desktop_firefox, mobile_chrome, api_json, bot_mimic
    FETCH_HEADERS_PROFILE: str = ""

    # Browser fetch queue (Phase 2 prep)
    # Set to True to enable routing of requires_browser=True requests
    BROWSER_FETCH_ENABLED: bool = False

    # ── Query Intelligence v2 ────────────────────────────────────────────────
    SEARCH_AUTO_MODE_ENABLED: bool = True
    SEARCH_AUTO_DB_COVERAGE_RATIO: float = 0.7
    SEARCH_AUTO_DB_MIN_RESULTS: int = 10
    SEARCH_AUTO_MAX_DISCOVERY_SOURCES: int = 3
    SEARCH_AUTO_MAX_PER_SOURCE_BUDGET: int = 120
    SEARCH_AUTO_MAX_TOTAL_BUDGET: int = 300

    # External source APIs
    PRODUCT_HUNT_TOKEN: str = ""
    SERPAPI_KEY: str = ""


settings = Settings()
