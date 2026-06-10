from datetime import datetime

from sqlalchemy import DateTime, Integer, String
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base


class Company(Base):
    __tablename__ = "companies"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    name: Mapped[str | None] = mapped_column(String(255), nullable=True)
    domain: Mapped[str | None] = mapped_column(String(255), unique=True, nullable=True, index=True)
    website: Mapped[str | None] = mapped_column(String(500), nullable=True)
    description: Mapped[str | None] = mapped_column(String(2000), nullable=True)
    industry: Mapped[str | None] = mapped_column(String(255), nullable=True)
    country: Mapped[str | None] = mapped_column(String(100), nullable=True)
    city: Mapped[str | None] = mapped_column(String(100), nullable=True)
    company_size: Mapped[str | None] = mapped_column(String(50), nullable=True)
    linkedin_url: Mapped[str | None] = mapped_column(String(500), nullable=True)
    status: Mapped[str] = mapped_column(String(50), default="new", nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow, nullable=False)
    # Populated by canonical merge pipeline; tracks last field update
    updated_at: Mapped[datetime | None] = mapped_column(
        DateTime, default=None, onupdate=datetime.utcnow, nullable=True
    )

    contacts: Mapped[list["Contact"]] = relationship("Contact", back_populates="company")
    signals: Mapped[list["Signal"]] = relationship("Signal", back_populates="company")
    raw_pages: Mapped[list["RawPage"]] = relationship("RawPage", back_populates="company")
    score: Mapped["CompanyScore | None"] = relationship("CompanyScore", back_populates="company", uselist=False)
    analysis: Mapped["CompanyAnalysis | None"] = relationship("CompanyAnalysis", back_populates="company", uselist=False)
    lead_list_entries: Mapped[list["LeadListCompany"]] = relationship("LeadListCompany", back_populates="company")
