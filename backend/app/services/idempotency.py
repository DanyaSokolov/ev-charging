"""Idempotency keys of the Web routes (О2.2).

One record is (user, operation, key) -> fingerprint of the body, state, saved response, expiry.
`run` must be called INSIDE the transaction of the domain change:

  1. pg_try_advisory_xact_lock on the triple: a second request with the same key that arrives
     while the first one is still in its transaction does not wait, it gets 409;
  2. a saved record with the same fingerprint -> the saved response; another body -> 422;
  3. otherwise the action runs in a savepoint and its result (success or a refusal by a domain
     rule) is inserted in the same transaction: the record and the domain change are committed
     together or not at all.

There is no separate "check, then insert": the lock is taken first and lives until commit.
"""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

from psycopg import AsyncConnection

from ..core import config
from ..core.problems import Problem
from ..domain.fingerprint import fingerprint
from ..repositories import idempotency as keys


@dataclass
class Outcome:
    """Result of a state-changing operation: what the route answers and what a repeat gets again."""

    status: int
    body: Any
    headers: dict[str, str] = field(default_factory=dict)
    replayed: bool = False


@dataclass(frozen=True)
class Call:
    """Who repeats what: the scope of one idempotency key."""

    user_id: str
    operation: str
    key: str
    payload: Any
    instance: str  # the request path, for Problem Details of a saved refusal


def require_key(value: str | None) -> str:
    if value is None or not value.strip():
        raise Problem(
            400,
            "idempotency-key-required",
            "Idempotency-Key header is required",
            "Запит, що змінює стан, має містити заголовок Idempotency-Key",
        )
    key = value.strip()
    if not 8 <= len(key) <= 128:
        raise Problem(400, "idempotency-key-invalid", "Idempotency-Key must be 8..128 characters")
    return key


async def _saved_outcome(conn: AsyncConnection, call: Call, digest: str) -> Outcome | None:
    saved = await keys.find(conn, call.user_id, call.operation, call.key)
    if saved is None:
        return None
    if not saved["alive"]:  # expired: the key may be used again
        await keys.delete(conn, call.user_id, call.operation, call.key)
        return None
    if saved["fingerprint"] != digest:
        raise Problem(
            422,
            "idempotency-key-reused",
            "Idempotency-Key was used with another request body",
            "Цей ключ уже використано з іншим тілом запиту",
        )
    return Outcome(saved["response_status"], saved["response_body"], saved["response_headers"], replayed=True)


async def _run_action(
    conn: AsyncConnection, call: Call, action: Callable[[], Awaitable[Outcome]]
) -> tuple[Outcome, str]:
    try:
        async with conn.transaction():  # savepoint: a refusal rolls back partial domain changes
            return await action(), "succeeded"
    except Problem as problem:
        if problem.status >= 500:
            raise
        return Outcome(problem.status, problem.body(call.instance), problem.headers), "rejected"


async def run(conn: AsyncConnection, call: Call, action: Callable[[], Awaitable[Outcome]]) -> Outcome:
    if not await keys.try_lock(conn, call.user_id, call.operation, call.key):
        raise Problem(
            409,
            "idempotency-key-in-progress",
            "A request with this key is still being processed",
            "Запит із цим ключем ще обробляється; повторіть пізніше",
            headers={"Retry-After": "1"},
        )
    digest = fingerprint(call.payload)
    saved = await _saved_outcome(conn, call, digest)
    if saved is not None:
        return saved
    outcome, state = await _run_action(conn, call, action)
    await keys.insert(
        conn,
        call.user_id,
        call.operation,
        call.key,
        digest,
        state,
        outcome.status,
        outcome.headers,
        outcome.body,
        config.IDEMPOTENCY_TTL_S,
    )
    return outcome
