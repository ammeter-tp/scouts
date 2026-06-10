from datetime import datetime
from enum import Enum
from typing import Literal

from pydantic import BaseModel, model_validator


class ExportStatus(str, Enum):
    pending = "pending"
    running = "running"
    completed = "completed"
    failed = "failed"


class ExportCreateRequest(BaseModel):
    format: Literal["csv", "xlsx"]
    list_id: int | None = None
    company_ids: list[int] | None = None

    @model_validator(mode="after")
    def check_source(self) -> "ExportCreateRequest":
        has_list = self.list_id is not None
        has_ids = bool(self.company_ids)
        if has_list and has_ids:
            raise ValueError("Provide either list_id or company_ids, not both")
        if not has_list and not has_ids:
            raise ValueError("Provide either list_id or company_ids")
        return self


class ExportResponse(BaseModel):
    id: int
    status: ExportStatus
    download_url: str | None = None
    created_at: datetime

    model_config = {"from_attributes": True}
