"""О6.2: replays the saved requests of the previous client (docs/client-v1.json) against the
running server and checks the answers. The file format is the one of the course kit
(docs/compat-table.md), so the teacher's `check --replay` reads the same file.

  uv run python compat.py [--user driver1]
"""

import json
import sys
import uuid

import httpx

from common import API, ROOT, check, client, login, note, run, title


def dig(body, path: str):
    value = body
    for part in path.split("."):
        value = value[int(part)] if isinstance(value, list) else value[part]
    return value


def replay(http: httpx.Client, label: str) -> bool:
    spec = json.loads((ROOT / "docs" / "client-v1.json").read_text(encoding="utf-8"))
    keys: dict[str, str] = {}
    saved: dict[str, str] = {}
    etags: dict[str, str] = {}
    good = True
    for step in spec["steps"]:
        path = step["path"]
        for name, value in saved.items():
            path = path.replace("{" + name + "}", value)
        headers = {}
        if step.get("idempotent"):
            keys[step["name"]] = str(uuid.uuid4())
            headers["Idempotency-Key"] = keys[step["name"]]
        if "same_key_as" in step:
            headers["Idempotency-Key"] = keys[step["same_key_as"]]
        if "if_match_from" in step:
            headers["If-Match"] = etags[step["if_match_from"]]
        reply = http.request(step["method"], path, json=step.get("body"), headers=headers)
        problems = []
        if reply.status_code != step["status"]:
            problems.append(f"статус {reply.status_code}, очікувався {step['status']}")
        body = reply.json() if reply.headers.get("content-type", "").startswith("application/") else None
        if "etag" in reply.headers:
            etags[step["name"]] = reply.headers["etag"]
        if not problems:
            if "save" in step:
                saved[step["save"]] = body["id"]
            if "same_id_as" in step and body["id"] != saved[step["same_id_as"]]:
                problems.append("інший id")
            for field in step.get("fields", []):
                try:
                    dig(body, field)
                except (KeyError, IndexError, TypeError):
                    problems.append(f"немає поля {field}")
        good &= check(f"[{label}] клієнт v1, крок {step['name']}: {step['method']} {step['path']} -> {reply.status_code}",
                      not problems, "; ".join(problems))
    return good


def main() -> None:
    user = sys.argv[sys.argv.index("--user") + 1] if "--user" in sys.argv else "driver1"
    title("О6.2. Збережені запити клієнта попередньої версії проти поточного сервера")
    version = httpx.get(f"{API}/health").json().get("version")
    note(f"сервер версії {version}; користувач {user}")
    replay(client(token=login(user)), f"сервер v{version}")


if __name__ == "__main__":
    run(main)
