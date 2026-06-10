from sqlalchemy import ForeignKey, Integer, JSON
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base


class CompanyScore(Base):
    __tablename__ = "company_scores"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    company_id: Mapped[int] = mapped_column(Integer, ForeignKey("companies.id", ondelete="CASCADE"), unique=True, nullable=False, index=True)
    score: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    factors: Mapped[dict | None] = mapped_column(JSON, nullable=True)

    company: Mapped["Company"] = relationship("Company", back_populates="score")
