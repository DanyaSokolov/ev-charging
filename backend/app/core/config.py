"""Settings from environment variables (compose.yaml, .env). One image runs every process."""

import os


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def _float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


def _str(name: str, default: str) -> str:
    return os.environ.get(name, default)


INSTANCE = _str("INSTANCE", "local")
APP_VERSION = "2"  # 1 - flat price only, 2 - time-of-day tariff (Web lab 6)

# ---- shared infrastructure -----------------------------------------------------------------
DATABASE_URL = _str("DATABASE_URL", "postgresql://app:app@localhost:5433/app")
POOL_MIN = _int("POOL_MIN", 1)
POOL_SIZE = _int("POOL_SIZE", 10)
POOL_TIMEOUT_S = _float("POOL_TIMEOUT_S", 2.0)
STATEMENT_TIMEOUT_MS = _int("STATEMENT_TIMEOUT_MS", 5000)
KAFKA_BOOTSTRAP = _str("KAFKA_BOOTSTRAP", "localhost:9095")
GROUP_ID = _str("GROUP_ID", INSTANCE)
PROBLEM_BASE = _str("PROBLEM_BASE", "https://ev-charging.example/problems/")
FAULTS = _str("FAULTS", "off") == "on"
FAULT_DIR = _str("FAULT_DIR", "/faults")
CLIENT_ORIGIN = _str("CLIENT_ORIGIN", "http://localhost:8081")

# ---- Web part: sessions, login, notifications ---------------------------------------------
# "protected": atomic conditional write; "unsafe": read, pause, write - only for UNSAFE_STATION
INVARIANT_MODE = _str("INVARIANT_MODE", "protected")
UNSAFE_STATION = _str("UNSAFE_STATION", "st-unsafe")
HOLD_TTL_S = _int("HOLD_TTL_S", 900)  # the driver must start charging before expires_at
START_GRACE_S = _int("START_GRACE_S", 120)
SESSION_TTL_S = _int("SESSION_TTL_S", 3600)  # lifetime of a login token
WS_TICKET_TTL_S = _int("WS_TICKET_TTL_S", 30)
IDEMPOTENCY_TTL_S = _int("IDEMPOTENCY_TTL_S", 86400)
CLEANUP_BATCH = _int("CLEANUP_BATCH", 500)
HOUSEKEEPING_PERIOD_S = _float("HOUSEKEEPING_PERIOD_S", 5.0)
DRAIN_DELAY_S = _float("DRAIN_DELAY_S", 3.0)  # /ready answers 503 this long before the listener closes
GRACEFUL_TIMEOUT_S = _int("GRACEFUL_TIMEOUT_S", 20)
WS_SEND_BUFFER = _int("WS_SEND_BUFFER", 100)
OUTBOX_BATCH = _int("OUTBOX_BATCH", 50)
OUTBOX_POLL_S = _float("OUTBOX_POLL_S", 0.3)
# the external system of the Web card: the station controller simulator
EXTERNAL_URL = _str("EXTERNAL_URL", "http://localhost:8090")
EXTERNAL_ROUTE = _str("EXTERNAL_ROUTE", "/start")
EXTERNAL_TIMEOUT_S = _float("EXTERNAL_TIMEOUT_S", 10.0)
# where the event worker sends the command "start the session" (the DPC part allocates power)
PLATFORM_URL = _str("PLATFORM_URL", "http://localhost:8000")
PLATFORM_TIMEOUT_S = _float("PLATFORM_TIMEOUT_S", 5.0)

# ---- DPC part: queue, pool, Ray, computation, report, stream, coordination ----------------
API_TOKEN = _str("API_TOKEN", "dev-token")  # service token of the DPC routes
QUEUE_CAPACITY = _int("QUEUE_CAPACITY", 50)
WORKERS = _int("WORKERS", 4)
RESOURCE_MODE = _str("RESOURCE_MODE", "locked")  # locked | unprotected (only test stations)
UNPROTECTED_GAP_MS = _int("UNPROTECTED_GAP_MS", 25)
EXECUTION = _str("EXECUTION", "local")  # local | ray
IN_FLIGHT_LIMIT = _int("IN_FLIGHT_LIMIT", 8)
RECEIVER_DELAY_MS = _int("RECEIVER_DELAY_MS", 0)
SLOW_MIN_MS = _int("SLOW_MIN_MS", 200)  # the slow call of the card: 200-800 ms
SLOW_MAX_MS = _int("SLOW_MAX_MS", 800)
RAY_ADDRESS = _str("RAY_ADDRESS", "ray://localhost:10001")
RAY_MAX_RETRIES = _int("RAY_MAX_RETRIES", 5)
API_INTERNAL_URL = _str("API_INTERNAL_URL", "http://api:8000")  # where Ray tasks deliver effects
P_MAX_KW = _float("P_MAX_KW", 150.0)  # P(t) = P_MAX / (1 + t / TAU)
TAU_H = _float("TAU_H", 0.5)
COMPUTE_START = _str("COMPUTE_START", "spawn")  # spawn | fork | forkserver
COMPUTE_PORTION = _int("COMPUTE_PORTION", 200_000)
RUNNER_URL = _str("RUNNER_URL", "http://localhost:8000")  # spark-runner
DATA_DIR = _str("DATA_DIR", "/data")
EVENTS_TOPIC = _str("EVENTS_TOPIC", "charger-telemetry")
WATERMARK_MINUTES = _int("WATERMARK_MINUTES", 2)
ETCD_URL = _str("ETCD_URL", "http://localhost:2379")
ROLE_KEY = _str("ROLE_KEY", "/roles/power-balancer")
FENCING = _str("FENCING", "on") == "on"
# the coordinator processes (app.workers.coordinator)
LEASE_TTL_S = _int("LEASE_TTL_S", 5)
BALANCER_STATION = _str("BALANCER_STATION", "st-balance")
BALANCE_RAMP_S = _float("BALANCE_RAMP_S", 1.5)  # between the decreases and the increase of a plan
BALANCE_IDLE_S = _float("BALANCE_IDLE_S", 6.0)  # between two plans
