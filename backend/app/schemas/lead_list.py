from datetime import datetime

from pydantic import BaseModel, field_validator


class LeadListCreateRequest(BaseModel):
    name: str

    @field_validator("name")
    @classmethod
    def name_not_empty(cls, v: str) -> str:
        v = v.strip()
        if not v:
            raise ValueError("name must not be empty")
        return v


class LeadListResponse(BaseModel):
    id: int
    name: str
    created_at: datetime
    companies_count: int = 0

    model_config = {"from_attributes": True}


class CompanyInListResponse(BaseModel):
    id: int
    name: str | None
    website: str | None
    industry: str | None
    country: str | None
    city: str | None
    score: int | None = None

    model_config = {"from_attributes": True}


class LeadListDetailResponse(BaseModel):
    id: int
    name: str
    created_at: datetime
    companies: list[CompanyInListResponse] = []

    model_config = {"from_attributes": True}


class LeadListAddCompanyRequest(BaseModel):
    company_id: int
