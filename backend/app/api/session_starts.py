"""Routes of the session-start queue and of the shared resource (DPC labs 1 and 3)."""

from fastapi import APIRouter, Depends, Header, Request, Response

from ..models.generated import EffectDecision, RequestState, SessionStart, SessionStartAccepted, StationPower
from ..services import intake, power
from .service_token import require_service_token

router = APIRouter(prefix="/v1", dependencies=[Depends(require_service_token)])


@router.post("/session-starts", status_code=202)
async def create_session_start(
    body: SessionStart, response: Response, idempotency_key: str | None = Header(default=None, max_length=200)
) -> SessionStartAccepted:
    accepted = await intake.accept(body, idempotency_key)
    response.headers["Location"] = f"/v1/session-starts/{accepted.id}"
    if accepted.replayed:
        response.headers["Idempotent-Replayed"] = "true"
    return SessionStartAccepted.model_validate(accepted, from_attributes=True)


@router.get("/session-starts/{request_id}")
async def get_session_start(request_id: str) -> RequestState:
    return RequestState.model_validate(await intake.get_state(request_id))


@router.get("/station-power/{station_id}")
async def get_station_power(station_id: str) -> StationPower:
    return StationPower.model_validate(await power.station_state(station_id))


@router.post("/effects/session-start")
async def receive_effect(body: SessionStart, request: Request) -> EffectDecision:
    decision = await power.receive(body, request.state.request_id)
    return EffectDecision(
        session_id=body.session_id, decision=decision.decision, reason=decision.reason, duplicate=decision.duplicate
    )
