"""Routes of the parallel computation (DPC lab 2): the integral, its cancellation, the histogram."""

from fastapi import APIRouter, Depends, Query, Response

from ..models.generated import ComputeJob, ComputeRequest, Histogram
from ..services import compute, histogram
from .service_token import require_service_token

router = APIRouter(prefix="/v1", dependencies=[Depends(require_service_token)])


@router.post("/compute")
async def start_compute(request: ComputeRequest, response: Response) -> ComputeJob:
    job = compute.start(request)
    response.headers["Location"] = f"/v1/compute/{job.id}"
    if request.async_:
        response.status_code = 202
        return ComputeJob.model_validate(job.view())
    return ComputeJob.model_validate(await compute.finished(job))


@router.get("/compute/{job_id}")
async def get_compute(job_id: str) -> ComputeJob:
    return ComputeJob.model_validate(compute.get(job_id).view())


@router.delete("/compute/{job_id}", status_code=202)
async def cancel_compute(job_id: str) -> ComputeJob:
    return ComputeJob.model_validate(compute.cancel(job_id).view())


@router.get("/histogram")
async def get_histogram(
    sessions: int = Query(default=200_000, ge=1, le=20_000_000),
    workers: int = Query(default=1, ge=1, le=8),
    bin_kwh: float = Query(default=10.0, gt=0),
    seed: int = Query(default=19, ge=0),
) -> Histogram:
    return Histogram.model_validate(await histogram.build(sessions, workers, bin_kwh, seed))
