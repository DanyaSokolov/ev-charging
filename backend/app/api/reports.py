"""Routes of the batch report (DPC lab 4)."""

from fastapi import APIRouter, Depends, Path, Query

from ..models.generated import Report, ReportComparison, ReportReference, ReportRefresh, ReportRun, ReportStarted
from ..services import reports
from .service_token import require_service_token

router = APIRouter(prefix="/v1/reports/main", dependencies=[Depends(require_service_token)])

DATASET = Query(default="small", pattern=r"^[a-z0-9-]{1,40}$")
ROW_LIMIT = Query(default=100_000, ge=0)


@router.post("/refresh", status_code=202)
async def refresh(body: ReportRefresh | None = None) -> ReportStarted:
    return ReportStarted.model_validate(await reports.refresh(body))


@router.get("")
async def get_report(dataset: str = DATASET, limit: int = ROW_LIMIT) -> Report:
    return Report.model_validate(await reports.get_report(dataset, limit))


@router.get("/reference")
async def get_reference(dataset: str = DATASET, limit: int = ROW_LIMIT) -> ReportReference:
    return ReportReference.model_validate(await reports.get_reference(dataset, limit))


@router.get("/compare")
async def get_compare(dataset: str = DATASET) -> ReportComparison:
    return ReportComparison.model_validate(await reports.compare(dataset))


@router.get("/runs/{run}")
async def get_run(run: str = Path(pattern=r"^[A-Za-z0-9-]{1,60}$"), dataset: str = DATASET) -> ReportRun:
    return ReportRun.model_validate(await reports.get_run(dataset, run))
