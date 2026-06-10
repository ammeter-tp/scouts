# Import all models so Alembic can discover them via Base.metadata
from app.models.user import User  # noqa: F401
from app.models.company import Company  # noqa: F401
from app.models.contact import Contact  # noqa: F401
from app.models.signal import Signal  # noqa: F401
from app.models.score import CompanyScore  # noqa: F401
from app.models.raw_page import RawPage  # noqa: F401
from app.models.analysis import CompanyAnalysis  # noqa: F401
from app.models.lead_list import LeadList, LeadListCompany  # noqa: F401
from app.models.export import Export  # noqa: F401

# Discovery subsystem models
from app.discovery.models.source import DiscoverySource  # noqa: F401
from app.discovery.models.job import DiscoveryJob  # noqa: F401
from app.discovery.models.job_source import DiscoveryJobSource  # noqa: F401
from app.discovery.models.job_result import DiscoveryJobResult  # noqa: F401

# Fetch Layer models (crawl_runs, fetch_requests, fetch_results, raw_artifacts)
from app.discovery.fetch.models import (  # noqa: F401
    CrawlRun,
    FetchRequest,
    FetchResult,
    RawArtifact,
)

# Anti-Ban Foundation models
from app.discovery.fetch.health import SourceHealthStats  # noqa: F401

# Parse / Normalize / Merge Layer models
from app.discovery.parse.models import (  # noqa: F401
    ParsedCompany,
    ParsedContact,
    ParsedSocial,
    FieldProvenance,
)

# Verification Layer models
from app.discovery.verification.models import (  # noqa: F401
    EmailVerification,
    PhoneVerification,
    SocialVerification,
    VerificationSummary,
)

# Dataset / Open Data Ingestion Layer models
from app.discovery.datasets.models import (  # noqa: F401
    DatasetSource,
    DatasetImportJob,
    DatasetRecord,
)

# Read Models & Speed Layer
from app.read_models.company_read_model import CompanyReadModel  # noqa: F401
