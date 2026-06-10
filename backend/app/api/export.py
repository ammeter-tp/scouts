from pathlib import Path

from fastapi import APIRouter, Depends, HTTPException, Request, status
from fastapi.responses import FileResponse
from sqlalchemy.orm import Session

from app.api.deps import current_user
from app.core.rate_limit import limiter
from app.db.session import get_db
from app.models.export import Export
from app.models.user import User
from app.schemas.export import ExportCreateRequest, ExportResponse, ExportStatus
from app.services.export_service import create_export_record

router = APIRouter(prefix="/export", tags=["export"])


def _to_response(record: Export, request: Request) -> ExportResponse:
    """Build ExportResponse, injecting download_url when the export is ready."""
    download_url = None
    if record.status == ExportStatus.completed and record.file_path:
        download_url = str(request.url_for("download_export", export_id=record.id))
    return ExportResponse(
        id=record.id,
        status=ExportStatus(record.status),
        download_url=download_url,
        created_at=record.created_at,
    )


@router.post("", response_model=ExportResponse, status_code=202)
@limiter.limit("10/minute")
def start_export(
    request: Request,
    body: ExportCreateRequest,
    db: Session = Depends(get_db),
    user: User = Depends(current_user),
):
    record = create_export_record(db, user.id)

    from app.workers.export_tasks import export_job
    export_job.delay(
        export_id=record.id,
        user_id=user.id,
        fmt=body.format,
        list_id=body.list_id,
        company_ids=body.company_ids,
    )

    return _to_response(record, request)


@router.get("/{export_id}", response_model=ExportResponse)
def get_export(
    export_id: int,
    request: Request,
    db: Session = Depends(get_db),
    user: User = Depends(current_user),
):
    record = (
        db.query(Export)
        .filter(Export.id == export_id, Export.user_id == user.id)
        .first()
    )
    if not record:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Export not found")
    return _to_response(record, request)


@router.get("/{export_id}/download", name="download_export")
def download_export(
    export_id: int,
    db: Session = Depends(get_db),
    user: User = Depends(current_user),
):
    record = (
        db.query(Export)
        .filter(Export.id == export_id, Export.user_id == user.id)
        .first()
    )
    if not record:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Export not found")

    if record.status != ExportStatus.completed:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Export is not ready yet (status: {record.status})",
        )

    if not record.file_path or not Path(record.file_path).exists():
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Export file not found on disk",
        )

    file_path = Path(record.file_path)
    media_type = (
        "text/csv"
        if file_path.suffix == ".csv"
        else "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    )
    return FileResponse(
        path=str(file_path),
        media_type=media_type,
        filename=file_path.name,
    )
