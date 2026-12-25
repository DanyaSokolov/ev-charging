"""Small helpers that turn results of the services into HTTP responses."""

from fastapi.responses import JSONResponse

from ..services.idempotency import Outcome


def from_outcome(outcome: Outcome) -> JSONResponse:
    """A saved refusal is answered as Problem Details, exactly as the first time."""
    media = "application/problem+json" if outcome.status >= 400 else "application/json"
    headers = dict(outcome.headers)
    if outcome.replayed:
        headers["Idempotency-Replayed"] = "true"
    return JSONResponse(outcome.body, status_code=outcome.status, headers=headers, media_type=media)
