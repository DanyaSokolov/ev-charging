"""The plan of the power balancer (DPC lab 6): one post of a station gets the priority limit.

BASE_KW for every post and PRIORITY_KW for one: 3 * 40 + 80 = 200 kW, the limit of the station
with four posts. A plan moves the priority to the next post: first every decrease, then (after
the chargers ramped down) the single increase, so that the sum never exceeds the limit.
"""

from dataclasses import dataclass

BASE_KW = 40
PRIORITY_KW = 80


@dataclass(frozen=True)
class Plan:
    target: str  # the post that gets PRIORITY_KW
    decreases: list[tuple[str, int]]  # (post, new limit), applied before the increase


def next_plan(posts: list[dict]) -> Plan:
    """`posts` are rows {post_id, limit_kw}. The priority moves to the post after the current one."""
    ordered = sorted(posts, key=lambda post: post["post_id"])
    names = [post["post_id"] for post in ordered]
    current = next((i for i, post in enumerate(ordered) if post["limit_kw"] > BASE_KW), None)
    target = names[-1] if current is None else names[(current + 1) % len(names)]
    decreases = []
    for post in ordered:
        wanted = PRIORITY_KW if post["post_id"] == target else BASE_KW
        if wanted < post["limit_kw"]:
            decreases.append((post["post_id"], wanted))
    return Plan(target, decreases)
