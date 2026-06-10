"""
Export service.

Collects company data from the DB and writes CSV or XLSX files
into the ./exports/ directory (mounted as a volume in Docker).
"""
import csv
import json
import logging
import os
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

import openpyxl
from sqlalchemy.orm import Session

from app.models.company import Company
from app.models.contact import Contact
from app.models.export import Export
from app.models.lead_list import LeadListCompany
from app.models.score import CompanyScore
from app.models.signal import Signal
from app.schemas.export import ExportStatus

logger = logging.getLogger(__name__)

EXPORTS_DIR = Path("/app/exports")


# ── row dataclass ─────────────────────────────────────────────────

COLUMNS = [
    "company_name", "website", "domain", "industry",
    "country", "city", "linkedin_url",
    "email", "phone", "score", "signals",
]


@dataclass
class ExportRow:
    company_name: str = ""
    website: str = ""
    domain: str = ""
    industry: str = ""
    country: str = ""
    city: str = ""
    linkedin_url: str = ""
    email: str = ""
    phone: str = ""
    score: str = ""
    signals: str = ""

    def as_list(self) -> list[str]:
        return [getattr(self, col) for col in COLUMNS]


# ── data collection ───────────────────────────────────────────────

def _collect_company_ids(
    db: Session,
    list_id: int | None,
    company_ids: list[int] | None,
) -> list[int]:
    if list_id is not None:
        rows = db.query(LeadListCompany.company_id).filter(
            LeadListCompany.list_id == list_id
        ).all()
        return [r.company_id for r in rows]
    return company_ids or []


def _build_rows(db: Session, ids: list[int]) -> list[ExportRow]:
    if not ids:
        return []

    companies = db.query(Company).filter(Company.id.in_(ids)).all()
    company_map = {c.id: c for c in companies}

    # Contacts — use sets to deduplicate before joining
    contacts = db.query(Contact).filter(Contact.company_id.in_(ids)).all()
    emails_map: dict[int, set[str]] = {}
    phones_map: dict[int, set[str]] = {}
    for c in contacts:
        if c.email:
            emails_map.setdefault(c.company_id, set()).add(c.email)
        if c.phone:
            phones_map.setdefault(c.company_id, set()).add(c.phone)

    # Scores
    score_rows = db.query(CompanyScore).filter(CompanyScore.company_id.in_(ids)).all()
    score_map = {s.company_id: s.score for s in score_rows}

    # Signals — collect unique keys with value "true"
    signal_rows = db.query(Signal).filter(Signal.company_id.in_(ids)).all()
    signal_map: dict[int, set[str]] = {}
    for s in signal_rows:
        if s.value == "true":
            signal_map.setdefault(s.company_id, set()).add(s.key)

    rows: list[ExportRow] = []
    for cid in ids:
        company = company_map.get(cid)
        if not company:
            continue
        rows.append(ExportRow(
            company_name=company.name or "",
            website=company.website or "",
            domain=company.domain or "",
            industry=company.industry or "",
            country=company.country or "",
            city=company.city or "",
            linkedin_url=company.linkedin_url or "",
            email=", ".join(emails_map.get(cid, [])),
            phone=", ".join(phones_map.get(cid, [])),
            score=str(score_map[cid]) if cid in score_map else "",
            signals=", ".join(signal_map.get(cid, [])),
        ))

    return rows


# ── file generation ───────────────────────────────────────────────

def _write_csv(rows: list[ExportRow], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(COLUMNS)
        for row in rows:
            writer.writerow(row.as_list())


def _write_xlsx(rows: list[ExportRow], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Leads"

    # Header row with bold style
    header_font = openpyxl.styles.Font(bold=True)
    for col_idx, col_name in enumerate(COLUMNS, start=1):
        cell = ws.cell(row=1, column=col_idx, value=col_name)
        cell.font = header_font

    for row_idx, row in enumerate(rows, start=2):
        for col_idx, value in enumerate(row.as_list(), start=1):
            ws.cell(row=row_idx, column=col_idx, value=value)

    # Auto-width
    for col in ws.columns:
        max_len = max((len(str(cell.value or "")) for cell in col), default=10)
        ws.column_dimensions[col[0].column_letter].width = min(max_len + 2, 50)

    wb.save(path)


# ── orchestrator ──────────────────────────────────────────────────

def run_export(
    db: Session,
    export_id: int,
    fmt: str,
    list_id: int | None,
    company_ids: list[int] | None,
) -> str:
    """
    Build the export file and return its relative path.
    Caller is responsible for updating Export.status.
    """
    ids = _collect_company_ids(db, list_id, company_ids)
    rows = _build_rows(db, ids)

    filename = f"export_{export_id}_{uuid.uuid4().hex[:8]}.{fmt}"
    file_path = EXPORTS_DIR / filename

    if fmt == "csv":
        _write_csv(rows, file_path)
    elif fmt == "xlsx":
        _write_xlsx(rows, file_path)
    else:
        raise ValueError(f"Unsupported format: {fmt}")

    logger.info("export %d: wrote %d rows to %s", export_id, len(rows), file_path)
    return str(file_path)


# ── DB helpers ────────────────────────────────────────────────────

def create_export_record(db: Session, user_id: int) -> Export:
    record = Export(user_id=user_id, status=ExportStatus.pending)
    db.add(record)
    db.commit()
    db.refresh(record)
    return record


def update_export_status(
    db: Session,
    export_id: int,
    status: ExportStatus,
    file_path: str | None = None,
) -> None:
    record = db.query(Export).filter(Export.id == export_id).first()
    if record:
        record.status = status
        if file_path:
            record.file_path = file_path
        db.commit()
