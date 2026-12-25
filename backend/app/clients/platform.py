"""Client of the DPC part: the command "start of a session" (joint project, card C19 §6).

Web does not allocate station power itself. It sends the command to the DPC route
`POST /v1/session-starts` and reads the decision from `GET /v1/session-starts/{id}`. The request
and the answer are the DTOs generated from the shared contract (openapi.yaml). The key of the
effect is the session id, so a repeated command gets the decision that was made once.
"""

import asyncio

import httpx

from ..core import config
from ..core.background import pause
from ..models.generated import SessionStart, SessionStartAccepted, SessionStartState
from .retry import Temporary, until_final

POLL_S = 0.2
FINAL = ("done", "rejected", "failed")


def client() -> httpx.AsyncClient:
    return httpx.AsyncClient(
        base_url=config.PLATFORM_URL,
        timeout=config.PLATFORM_TIMEOUT_S,
        headers={"Authorization": f"Bearer {config.API_TOKEN}"},
    )


def _decision(reply: httpx.Response) -> SessionStartAccepted:
    """`id`, `state` and `reason` are common to the answers of both routes (202 and the state)."""
    if reply.status_code in (429, 502, 503, 504):  # the queue is full or the service restarts
        raise Temporary(f"HTTP {reply.status_code}")
    if reply.status_code not in (200, 202):
        refusal = f"платформа відхилила команду (HTTP {reply.status_code})"
        return SessionStartAccepted(id="", state=SessionStartState("failed"), reason=refusal)
    body = reply.json()
    return SessionStartAccepted(id=body["id"], state=body["state"], reason=body.get("reason"))


async def _submit(http: httpx.AsyncClient, command: SessionStart, trace: dict[str, str]) -> SessionStartAccepted:
    reply = await http.post(
        "/v1/session-starts", json=command.model_dump(), headers={"Idempotency-Key": command.session_id, **trace}
    )
    return _decision(reply)


async def _read(http: httpx.AsyncClient, request_id: str, trace: dict[str, str]) -> SessionStartAccepted:
    return _decision(await http.get(f"/v1/session-starts/{request_id}", headers=trace))


async def request_power(
    http: httpx.AsyncClient, command: SessionStart, trace: dict[str, str], stop: asyncio.Event
) -> SessionStartAccepted:
    """The final decision of DPC: `done` (power allocated), `rejected` (limit) or `failed`."""
    key = command.session_id
    decision = await until_final(lambda: _submit(http, command, trace), stop, what="platform", key=key)
    while decision.state.root not in FINAL:
        await pause(stop, POLL_S)
        decision = await until_final(lambda: _read(http, key, trace), stop, what="platform", key=key)
    return decision
