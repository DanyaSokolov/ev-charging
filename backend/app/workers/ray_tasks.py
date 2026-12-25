"""The Ray task of DPC lab 3. The executor performs the slow call and DELIVERS the effect through
the HTTP effect route; the resource is changed by the receiver, never by the executor.

The effect key is the session_id passed as an argument, so every attempt of the task delivers
the same key. `fault("after_effect_before_ack")` stands after the receiver has answered and
before the task returns: the worker process dies, Ray retries the task (max_retries), the retry
delivers the same key and gets the stored decision.
"""

import time

import httpx
import ray

from ..core import config
from ..core.faults import fault
from ..core.jsonlog import log
from ..domain.power import Decision
from ..models.generated import EffectDecision, SessionStart

DELIVERY_TIMEOUT_S = 60


# num_cpus=0.25: the task mostly waits for the controller; IN_FLIGHT_LIMIT of api bounds the load, not CPU slots
@ray.remote(num_cpus=0.25, max_retries=config.RAY_MAX_RETRIES, retry_exceptions=False)
def start_session(session_id: str, station_id: str, kw: int, slow_ms: int, api_url: str, token: str) -> dict:
    time.sleep(slow_ms / 1000)  # the command to the station controller

    effect = SessionStart(session_id=session_id, station_id=station_id, kw=kw)
    reply = httpx.post(
        f"{api_url}/v1/effects/session-start",
        json=effect.model_dump(),
        headers={"Authorization": f"Bearer {token}"},
        timeout=DELIVERY_TIMEOUT_S,
    )
    reply.raise_for_status()
    decision = EffectDecision.model_validate(reply.json())
    log("ray.effect_delivered", session_id=session_id, duplicate=decision.duplicate)

    fault("after_effect_before_ack")
    return decision.model_dump()


def as_decision(result: dict) -> Decision:
    """The value a finished task returned, as the domain decision."""
    answer = EffectDecision.model_validate(result)
    return Decision(answer.decision, answer.reason, answer.duplicate)
