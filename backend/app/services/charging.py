"""Handling of domain events by the event worker (Web О4.3) - the joint scenario Web -> DPC.

`charging.requested` (the command of the route POST /v1/sessions/{id}/starts):
  1. DPC decides about the station power (clients/platform.py): `done` or a refusal;
  2. only with the power granted the station controller is called with Idempotency-Key equal to
     the operation id (clients/station_controller.py);
  3. ONE local transaction writes the mark (handler, event), the state of the operation, the
     change of the session, the notification and its outbox row.
Neither external call is part of the local transaction. A crash between an external answer and
the commit repeats the message: DPC returns the decision made once for the session id, the
controller returns the remembered result of the key, the mark keeps the local effect single.

A refusal at any step is final for the session: it becomes `cancelled`, the connector is free and
the power (if DPC has granted it) is returned through `power.release` in the same transaction.

`charging.finished` v1 and v2 (Web ЛР6): both schemas are handled; v2 adds the cost breakdown.
"""

import asyncio
from dataclasses import dataclass
from datetime import UTC, datetime

import httpx
from psycopg import AsyncConnection

from ..clients import platform, station_controller
from ..core import db
from ..core.faults import fault
from ..core.jsonlog import log
from ..core.tracing import trace_id
from ..domain import events
from ..models.generated import SessionStart
from ..repositories import notifications as marks
from ..repositories import operations, sessions, stations
from . import notifications, outbox, power

HANDLER = "worker"
POWER_REASONS = {"limit-exceeded": "недостатньо вільної потужності станції"}


@dataclass(frozen=True)
class Clients:
    platform: httpx.AsyncClient
    controller: httpx.AsyncClient


@dataclass(frozen=True)
class Decision:
    accepted: bool
    detail: dict  # effect_id for a start, reason for a refusal


async def _decide(data: dict, clients: Clients, trace: dict[str, str], stop: asyncio.Event) -> Decision:
    """Both external steps; raises `Stopping` if the process is asked to stop while waiting."""
    command = SessionStart(session_id=data["session_id"], station_id=data["station_id"], kw=data["kw"])
    granted = await platform.request_power(clients.platform, command, trace, stop)
    if granted.state.root != "done":
        reason = POWER_REASONS.get(granted.reason or "", granted.reason or "платформа не виділила потужність")
        return Decision(False, {"reason": reason, "stage": "power"})
    body = {"session_id": data["session_id"], "connector_id": data["connector_id"], "kw": data["kw"]}
    result = await station_controller.start(clients.controller, data["operation_id"], body, trace, stop)
    if result.get("status") == "accepted":
        return Decision(True, {"effect_id": result.get("effect_id")})
    return Decision(False, {"reason": result.get("reason", "контролер станції відхилив запуск"), "stage": "controller"})


async def _commit_started(
    conn: AsyncConnection, event: dict, effect_id: str | None, traceparent: str | None
) -> dict | None:
    """held -> charging. None: the session is no longer held (a guard; an active operation blocks it)."""
    data = event["data"]
    session = await sessions.mark_charging(conn, data["session_id"])
    if session is None:
        return None
    started = {"session_id": data["session_id"], "user_id": data["user_id"], "operation_id": data["operation_id"]}
    await outbox.emit(
        conn,
        topic=events.DOMAIN_TOPIC,
        key=data["session_id"],
        event_type=events.CHARGING_STARTED,
        entity_id=data["session_id"],
        entity_version=session["version"],
        data=started | {"effect_id": effect_id},
        traceparent=traceparent,
    )
    await notifications.add(
        conn,
        user_id=data["user_id"],
        kind="charging.started",
        dedup_key=f"event:{event['id']}",
        payload={
            "session_id": data["session_id"],
            "operation_id": data["operation_id"],
            "connector_id": data["connector_id"],
            "text": "Заряджання почалося",
        },
    )
    return {"effect_id": effect_id, "session_status": "charging"}


async def _commit_refused(conn: AsyncConnection, event: dict, detail: dict, traceparent: str | None) -> dict:
    """The session ends: held -> cancelled, the connector and the granted power are returned."""
    data = event["data"]
    cancelled = await sessions.mark_cancelled(conn, data["session_id"], datetime.now(UTC))
    if cancelled is not None:
        await stations.release(conn, cancelled["connector_id"])
    released = await power.release(conn, data["session_id"])
    failed = {"session_id": data["session_id"], "user_id": data["user_id"], "operation_id": data["operation_id"]}
    await outbox.emit(
        conn,
        topic=events.DOMAIN_TOPIC,
        key=data["session_id"],
        event_type=events.CHARGING_FAILED,
        entity_id=data["session_id"],
        entity_version=cancelled["version"] if cancelled else 1,
        data=failed | detail,
        traceparent=traceparent,
    )
    await notifications.add(
        conn,
        user_id=data["user_id"],
        kind="charging.rejected",
        dedup_key=f"event:{event['id']}",
        payload={
            "session_id": data["session_id"],
            "operation_id": data["operation_id"],
            "text": "Запуск заряджання відхилено",
            "reason": detail["reason"],
        },
    )
    return detail | {"session_status": "cancelled", "power_released": released}


async def _commit(event: dict, decision: Decision, traceparent: str | None) -> str | None:
    """The single local transaction of the result. None: another delivery has already committed."""
    async with db.connection() as conn, conn.transaction():
        if not await marks.mark_processed(conn, HANDLER, event["id"]):
            return None
        outcome = None
        if decision.accepted:
            outcome = await _commit_started(conn, event, decision.detail.get("effect_id"), traceparent)
        final = "succeeded" if outcome is not None else "failed"
        if outcome is None:
            detail = (
                decision.detail if not decision.accepted else {"reason": "сесія вже не в стані held", "stage": "local"}
            )
            outcome = await _commit_refused(conn, event, detail, traceparent)
        await operations.finish(conn, event["data"]["operation_id"], final, outcome)
    return final


async def start_charging(event: dict, clients: Clients, trace: dict[str, str], stop: asyncio.Event) -> None:
    operation_id = event["data"]["operation_id"]
    async with db.connection() as conn:
        if await marks.is_processed(conn, HANDLER, event["id"]):
            log("worker.duplicate", event_id=event["id"], operation_id=operation_id)
            return
        await operations.mark_running(conn, operation_id)

    decision = await _decide(event["data"], clients, trace, stop)
    fault("after_external_before_commit")  # the external effect exists; the local result is not committed yet

    final = await _commit(event, decision, trace.get("traceparent"))
    if final is not None:
        trace_field = {"trace_id": trace_id(trace.get("traceparent"))} if trace else {}
        log("worker.operation_done", operation_id=operation_id, status=final, event_id=event["id"], **trace_field)


async def session_finished(event: dict) -> None:
    """Schema v1: energy and cost. Schema v2 adds `pricing` and `cost_breakdown`; a v1 event is
    still accepted, its notification simply has no breakdown."""
    data = event["data"]
    payload = {
        "session_id": data["session_id"],
        "text": "Сесію завершено",
        "energy_kwh": data.get("energy_kwh"),
        "cost": {"amount_minor": data.get("cost_minor"), "currency": data.get("currency", "UAH")},
    }
    if event["type"] == events.CHARGING_FINISHED_V2:
        payload |= {"pricing": data.get("pricing"), "cost_breakdown": data.get("cost_breakdown")}
    async with db.connection() as conn, conn.transaction():
        if not await marks.mark_processed(conn, HANDLER, event["id"]):
            return
        await notifications.add(
            conn, user_id=data["user_id"], kind="session.finished", dedup_key=f"event:{event['id']}", payload=payload
        )
    log("worker.session_finished", event_id=event["id"], schema=event["type"].rsplit(".", 1)[-1])


async def handle(event: dict, clients: Clients, trace: dict[str, str], stop: asyncio.Event) -> None:
    """Other event types (session.created, charging.started, ...) need no action of this handler."""
    try:
        if event["type"] == events.CHARGING_REQUESTED:
            await start_charging(event, clients, trace, stop)
        elif event["type"] in (events.CHARGING_FINISHED_V1, events.CHARGING_FINISHED_V2):
            await session_finished(event)
    except KeyError as exc:
        log("worker.skipped", reason=f"field {exc} is missing", event_id=event["id"], type=event["type"])
