# Import adapters to trigger @register_adapter decorators
from app.discovery.adapters.factory import AdapterFactory, AdapterNotRegisteredError, SourceConfig
from app.discovery.adapters import website  # noqa: F401
from app.discovery.adapters import directory_stub  # noqa: F401
from app.discovery.adapters import dataset_stub  # noqa: F401
from app.discovery.adapters import duckduckgo_web  # noqa: F401
from app.discovery.adapters import bing_rss_web  # noqa: F401
from app.discovery.adapters import hn_algolia_api  # noqa: F401
from app.discovery.adapters import yc_companies  # noqa: F401
from app.discovery.adapters import product_hunt  # noqa: F401
from app.discovery.adapters import clutch  # noqa: F401
from app.discovery.adapters import search_api  # noqa: F401

__all__ = [
    "AdapterFactory",
    "AdapterNotRegisteredError",
    "SourceConfig",
]
