"""Coordinator of the role "power balancer" (DPC lab 6): `python -m app.workers.coordinator`,
services coordinator-a and coordinator-b.

Role: at most one coordinator distributes the power limit of a station between its posts.
  1. A lease with TTL = LEASE_TTL_S; the role key is created with this lease only if it does not
     exist - one etcd transaction.
  2. The generation is the create_revision of the role key: etcd revisions only grow, so every new
     owner gets a larger number. It is neither a clock nor a random number.
  3. The owner registers its generation on the resource (api) and sends it with every write. The
     RESOURCE checks it in the transaction of the write; this process only reports what it was told.
  4. The lease is renewed every TTL/3. When the renewal fails or returns TTL 0 the role is lost.
  5. Without the role: wait until the key disappears and try again.

A balancing plan is applied as a unit: decreases, a pause for the chargers to ramp down, then the
increase. Ownership is checked before a plan, not between its writes - the classic check-then-act
gap. If the process is paused inside a plan for longer than the TTL, it wakes up and still sends
the rest of the plan with its old generation: exactly the write that fencing must reject.
"""

import contextlib
import json
import signal
import threading
import time
import urllib.error
import urllib.request

from ..core import config
from ..core.etcd import Etcd
from ..core.jsonlog import log
from ..domain import balancing
from ..models.generated import GenerationRegistration, LimitWrite

API_TIMEOUT_S = 5
ACQUIRE_RETRY_S = 0.2  # the key exists: its owner is alive or its lease has not expired yet
RETRY_S = 0.5
STATION = config.BALANCER_STATION

stop = threading.Event()


def api(method: str, path: str, body: dict | None = None) -> tuple[int, dict]:
    """One call of the platform API -> (status, JSON body); OSError when there is no answer."""
    request = urllib.request.Request(
        config.API_INTERNAL_URL + path,
        data=json.dumps(body).encode() if body is not None else None,
        method=method,
        headers={"Authorization": f"Bearer {config.API_TOKEN}", "Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=API_TIMEOUT_S) as reply:
            return reply.status, json.loads(reply.read() or b"{}")
    except urllib.error.HTTPError as error:
        try:
            return error.code, json.loads(error.read() or b"{}")
        except ValueError:
            return error.code, {}


class Role:
    """Ownership of the role key through an etcd lease."""

    def __init__(self, client: Etcd) -> None:
        self.client = client
        self.lease: str | None = None
        self.generation: int | None = None
        self.owner = threading.Event()  # set while the last renewal confirmed the lease

    def try_acquire(self) -> bool:
        lease = self.client.grant(config.LEASE_TTL_S)
        if not self.client.put_if_absent(config.ROLE_KEY, config.INSTANCE, lease):
            self.client.revoke(lease)
            return False
        current = self.client.get(config.ROLE_KEY)
        if current is None or current["value"] != config.INSTANCE:
            return False
        self.lease, self.generation = lease, current["create_revision"]
        self.owner.set()
        threading.Thread(target=self._renew, args=(lease,), daemon=True).start()
        log("role.acquired", key=config.ROLE_KEY, generation=self.generation, lease=lease, ttl_s=config.LEASE_TTL_S)
        return True

    def _renew(self, lease: str) -> None:
        while not stop.is_set() and self.owner.is_set() and self.lease == lease:
            try:
                remaining = self.client.keepalive(lease)
            except OSError:
                remaining = 0
            if remaining <= 0:
                self.owner.clear()
                log("role.lost", generation=self.generation, reason="lease expired or etcd unreachable")
                return
            stop.wait(config.LEASE_TTL_S / 3)

    def release(self) -> None:
        self.owner.clear()
        if self.lease is not None:
            with contextlib.suppress(OSError):
                self.client.revoke(self.lease)  # the key disappears at once: a graceful hand-over
            self.lease = None


def register(role: Role) -> bool:
    """The new owner registers its generation on the resource before the first write."""
    body = GenerationRegistration(owner=config.INSTANCE, generation=role.generation).model_dump()
    while role.owner.is_set() and not stop.is_set():
        try:
            status, _ = api("POST", "/v1/coordinator/generations", body)
        except OSError as error:
            log("register.retry", error=type(error).__name__)
            stop.wait(RETRY_S)
            continue
        event = "generation.registered" if status == 200 else "generation.refused"
        log(event, generation=role.generation, status=status)
        return status == 200
    return False


def write(role: Role, plan: str, phase: str, post: str, limit_kw: int) -> bool:
    """One protected write; False means the resource rejected it (fencing) and the role is over."""
    op_id = f"{config.INSTANCE}-g{role.generation}-plan{plan}-{phase}-{post}"
    body = LimitWrite(limit_kw=limit_kw, owner=config.INSTANCE, generation=role.generation, op_id=op_id)
    try:
        status, reply = api("PUT", f"/v1/posts/{STATION}/{post}/limit", body.model_dump())
    except OSError as error:
        log("write.error", op_id=op_id, error=type(error).__name__)
        return True
    if status == 200:
        log("write.accepted", op_id=op_id, post=post, limit_kw=limit_kw, station_sum=reply.get("station_sum_after"))
        return True
    log("write.rejected", op_id=op_id, post=post, limit_kw=limit_kw, status=status, reason=reply.get("reason"))
    return status != 409


def read_posts() -> list[dict] | None:
    try:
        status, state = api("GET", f"/v1/posts/{STATION}")
    except OSError:
        return None
    return state["posts"] if status == 200 else None


def apply_plan(role: Role, number: int, plan: balancing.Plan) -> bool:
    """The plan as a unit: every decrease, the ramp-down pause, then the increase - sent without
    asking again who owns the role. False: the resource rejected a write."""
    name = f"{number}-to-{plan.target}"
    for post, limit_kw in plan.decreases:
        if not write(role, name, "decrease", post, limit_kw):
            return False
    time.sleep(config.BALANCE_RAMP_S)  # the chargers ramp down (a pause of the process may land here)
    return write(role, name, "increase", plan.target, balancing.PRIORITY_KW)


def balance(role: Role) -> None:
    number = 0
    while role.owner.is_set() and not stop.is_set():  # ownership is checked here, before the plan
        posts = read_posts()
        if posts is None:
            stop.wait(RETRY_S)
            continue
        number += 1
        if not apply_plan(role, number, balancing.next_plan(posts)):
            log("role.fenced", generation=role.generation, note="the resource rejected the write; stepping down")
            break
        stop.wait(config.BALANCE_IDLE_S)
    role.release()


def wait_for_etcd(client: Etcd) -> None:
    while not stop.is_set():
        try:
            client.get(config.ROLE_KEY)
            return
        except OSError:
            time.sleep(1)


def main() -> None:
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    client = Etcd(config.ETCD_URL)
    wait_for_etcd(client)
    log("coordinator.started", lease_ttl_s=config.LEASE_TTL_S, role_key=config.ROLE_KEY, station=STATION)

    role = Role(client)
    while not stop.is_set():
        try:
            if not role.try_acquire():
                stop.wait(ACQUIRE_RETRY_S)
            elif register(role):
                balance(role)
            else:
                role.release()
        except OSError as error:
            log("etcd.error", error=type(error).__name__)
            role.owner.clear()
            stop.wait(1)
    role.release()
    log("coordinator.stopped")


if __name__ == "__main__":
    main()
