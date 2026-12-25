"""Generated from openapi.yaml by tools/gen_models.sh - do not edit by hand."""

from typing import Any, Literal

from pydantic import (
    AnyUrl,
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    RootModel,
    SecretStr,
    StrictBool,
    StrictInt,
)


class Error(BaseModel):
    field: str | None = None
    message: str | None = None


class Problem(BaseModel):
    type: AnyUrl
    title: str
    status: StrictInt
    detail: str | None = None
    instance: str | None = None
    errors: list[Error] | None = Field(
        None, description='Перелік неправильних полів (для 400 і 422)'
    )


class Money(BaseModel):
    amount_minor: StrictInt = Field(
        ..., description='Сума в мінімальних одиницях (копійках)'
    )
    currency: str = Field(..., examples=['UAH'])


class TariffPeriod(BaseModel):
    model_config = ConfigDict(
        extra='forbid',
    )
    start_hour: StrictInt = Field(..., ge=0, le=23)
    end_hour: StrictInt = Field(
        ...,
        description='Період — години `[start_hour, end_hour)` у часовій зоні станції',
        ge=1,
        le=24,
    )
    price_minor_per_kwh: StrictInt = Field(..., ge=0)


class LoginRequest(BaseModel):
    model_config = ConfigDict(
        extra='forbid',
    )
    login: str = Field(..., max_length=64, min_length=1)
    password: SecretStr = Field(..., max_length=128, min_length=1)


class ConnectorService(BaseModel):
    model_config = ConfigDict(
        extra='forbid',
    )
    state: Literal['service', 'available'] | None = 'service'


class FlagUpdate(BaseModel):
    model_config = ConfigDict(
        extra='forbid',
    )
    enabled: StrictBool


class Tariff(BaseModel):
    model_config = ConfigDict(
        extra='forbid',
    )
    periods: list[TariffPeriod] = Field(
        ...,
        description='Періоди мають покривати години 0–24 без проміжків і перетинів',
        max_length=24,
        min_length=1,
    )


class Price(Money):
    per: Literal['kWh'] | None = None


class Station(BaseModel):
    id: str
    address: str
    tz: str = Field(..., description='Назва часової зони станції (IANA)')
    limit_kw: StrictInt
    allocated_kw: StrictInt = Field(
        ..., description='Потужність, виділена DPC-частиною активним сесіям'
    )
    free_kw: StrictInt
    load_kw: float | None = Field(
        None,
        description='Фактичне навантаження станції, кВт — середнє останнього остаточного вікна потокової\nпанелі DPC (телеметрія постів); `null`, доки панель не має вікон цієї станції\n',
    )
    connectors: StrictInt | None = None
    connectors_available: StrictInt | None = None
    price: Price
    tariff: list[TariffPeriod] | None = Field(
        None,
        description='Тариф за годинами доби (з версії 2; порожній, доки не заповнено)',
    )


class Connector(BaseModel):
    id: str
    station_id: str
    max_kw: StrictInt
    status: Literal['available', 'occupied', 'service']


class CostBreakdownItem(BaseModel):
    from_: AwareDatetime | None = Field(None, alias='from')
    to: AwareDatetime | None = None
    price_minor_per_kwh: StrictInt | None = None
    energy_kwh: str | None = None
    amount_minor: StrictInt | None = None


class Session(BaseModel):
    id: str
    connector_id: str
    station_id: str
    kw: StrictInt = Field(
        ...,
        description='Потужність сесії, кВт (станція виділяє її під час запуску заряджання)',
    )
    target_percent: StrictInt | None = Field(None, ge=1, le=100)
    energy_kwh: str = Field(
        ...,
        description='Енергія, кВт·год; десятковий рядок із трьома знаками',
        examples=['15.000'],
    )
    cost: Money | None = None
    pricing: Literal['flat', 'tod'] | None = Field(
        None,
        description='Як обчислено вартість — єдина ціна чи тариф за годинами доби (з версії 2)',
    )
    cost_breakdown: list[CostBreakdownItem] | None = Field(
        None, description='Частини вартості на межах тарифу (з версії 2)'
    )
    status: Literal['held', 'charging', 'finished', 'expired', 'cancelled']
    version: StrictInt
    created_at: AwareDatetime
    expires_at: AwareDatetime = Field(
        ..., description='До цього моменту треба запустити заряджання'
    )
    started_at: AwareDatetime | None = None
    finished_at: AwareDatetime | None = None


class SessionCreate(BaseModel):
    """
    Потрібне рівно одне з полів `connector_id` і `station_id`
    """

    model_config = ConfigDict(
        extra='forbid',
    )
    connector_id: str | None = Field(None, max_length=64, min_length=1)
    station_id: str | None = Field(None, max_length=64, min_length=1)
    kw: StrictInt = Field(..., ge=1, le=350)


class SessionUpdate(BaseModel):
    model_config = ConfigDict(
        extra='forbid',
    )
    target_percent: StrictInt = Field(..., ge=1, le=100)


class Operation(BaseModel):
    id: str
    kind: str | None = None
    session_id: str | None = None
    status: Literal['pending', 'running', 'succeeded', 'failed']
    version: StrictInt
    result: dict[str, Any] | None = Field(
        None,
        description='Для succeeded — `effect_id`; для failed — `reason` і крок відмови `stage` (power | controller)',
    )
    created_at: AwareDatetime | None = None
    updated_at: AwareDatetime | None = None


class Notification(BaseModel):
    id: str
    position: StrictInt = Field(
        ..., description='Позиція в стрічці користувача; зростає без пропусків'
    )
    kind: Literal['charging.started', 'charging.rejected', 'session.finished']
    payload: dict[str, Any]
    created_at: AwareDatetime


class Flag(BaseModel):
    name: str
    enabled: StrictBool
    updated_at: AwareDatetime | None = None


class SessionStart(BaseModel):
    session_id: str = Field(
        ...,
        description='Ключ предметного ефекту «старт сесії»; він же ідентифікатор запиту',
        pattern='^[A-Za-z0-9._:-]{1,80}$',
    )
    station_id: str = Field(..., max_length=80, min_length=1)
    kw: StrictInt = Field(
        ..., description='Потужність, яку запитує сесія, кВт', ge=1, le=400
    )


class SessionStartState(
    RootModel[Literal['queued', 'processing', 'done', 'rejected', 'failed']]
):
    root: Literal['queued', 'processing', 'done', 'rejected', 'failed'] = Field(
        ...,
        description='rejected — відхилено за предметним правилом; failed — помилка оброблення',
    )


class SessionStartAccepted(BaseModel):
    id: str
    state: SessionStartState
    reason: str | None = Field(
        None, description='Причина відхилення, наприклад limit-exceeded'
    )


class RequestTiming(BaseModel):
    """
    Інтервали запиту області за монотонним годинником, мс
    """

    queue_ms: float | None = Field(None, description='Надходження → початок оброблення')
    process_ms: float | None = Field(
        None, description='Початок → завершення оброблення'
    )
    deliver_ms: float | None = Field(
        None, description='Завершення → перша видача кінцевого стану через GET'
    )
    order_ok: StrictBool | None = Field(
        None,
        description='Позначки йдуть у порядку надходження ≤ початок ≤ завершення ≤ видача',
    )


class RequestState(BaseModel):
    id: str
    state: SessionStartState
    reason: str | None = None
    session_id: str
    station_id: str
    kw: StrictInt
    execution: str | None = Field(
        None, description='Хто обробив запит — local (пул обробників) або ray'
    )
    timing: RequestTiming


class EffectDecision(BaseModel):
    session_id: str
    decision: Literal['accepted', 'rejected']
    reason: str | None = None
    duplicate: StrictBool = Field(
        ...,
        description='true — ефект уже було застосовано, повернуто збережене рішення',
    )


class StationPower(BaseModel):
    station_id: str
    limit_kw: StrictInt
    allocated_kw: StrictInt
    sessions: StrictInt = Field(
        ..., description='Кількість прийнятих і ще не звільнених стартів сесій'
    )
    sessions_kw: StrictInt = Field(
        ..., description='Сума kw цих стартів (за таблицею ефектів)'
    )
    released_sessions: StrictInt = Field(
        ..., description='Скільки прийнятих стартів уже повернули потужність станції'
    )
    invariant_ok: StrictBool = Field(
        ..., description='allocated_kw = sessions_kw і sessions_kw ≤ limit_kw'
    )


class ComputeRequest(BaseModel):
    a: float | None = Field(0, description='Початок проміжку, години', ge=0.0)
    b: float | None = Field(1, description='Кінець проміжку, години (a < b)')
    n: StrictInt = Field(
        ...,
        description='Кількість частин поділу проміжку (для методу Сімпсона — парна)',
        ge=2,
        le=2000000000,
    )
    workers: StrictInt | None = Field(1, description='Кількість процесів', ge=1, le=8)
    method: Literal['midpoint', 'trapezoid', 'simpson'] | None = 'midpoint'
    order: Literal['forward', 'reverse', 'kahan'] | None = Field(
        'forward',
        description='Порядок сумування всередині частини (kahan — компенсоване)',
    )
    mode: Literal['local', 'lock', 'none'] | None = Field(
        'local',
        description='local — локальні суми; lock — спільна сума з блокуванням; none — спільна сума без синхронізації (О2.4); спільна сума працює лише з методом midpoint',
    )
    sync_every: StrictInt | None = Field(
        1,
        description='Через скільки точок процес додає накопичене до спільної суми',
        ge=1,
        le=1000000,
    )
    p_max: float | None = Field(None, description='P_max, кВт (типово 150)', gt=0.0)
    tau: float | None = Field(None, description='tau, години (типово 0.5)', gt=0.0)
    start_method: Literal['spawn', 'fork', 'forkserver'] | None = Field(
        None, description='Спосіб запуску процесів (типово COMPUTE_START)'
    )
    async_: StrictBool | None = Field(
        False,
        alias='async',
        description='true — відповідь 202 одразу, стан через GET /v1/compute/{id}',
    )


class ComputeTiming(BaseModel):
    """
    З чого складається wall_s (секунди від початку розрахунку)
    """

    launch_s: float = Field(
        ..., description='Створення й запуск процесів (з боку батьківського процесу)'
    )
    first_begin_s: float
    last_begin_s: float = Field(..., description='Коли почала рахувати остання частина')
    compute_s: list[float] = Field(..., description='Час обчислення кожної частини')
    last_end_s: float
    collect_s: float = Field(
        ..., description='Збирання локальних сум і порівняння з еталоном'
    )


class ComputeResult(BaseModel):
    value: float = Field(..., description='Значення інтеграла, кВт·год')
    reference: float = Field(..., description='Еталон через первісну')
    error: float
    relative_error: float
    within_tolerance: StrictBool
    tolerance_relative: float
    wall_s: float
    workers: StrictInt
    n: StrictInt
    method: str
    order: str
    mode: str
    start_method: str
    cpus_visible: StrictInt | None
    timing: ComputeTiming
    ranges: list[list[StrictInt]] = Field(
        ..., description='Напіввідкриті діапазони частин [lo, hi) кожного процесу'
    )


class ComputeJob(BaseModel):
    id: str
    state: Literal['running', 'done', 'cancelled', 'failed']
    active_parts: StrictInt = Field(
        ..., description='Скільки частин ще обчислюється (скасування — до нуля)'
    )
    result: ComputeResult | None = Field(None, description='Немає після скасування')
    error: str | None = None
    stopped_after_s: float | None = Field(
        None, description='За скільки секунд після DELETE зупинилися всі частини'
    )


class Histogram(BaseModel):
    quantity: str
    sessions: StrictInt
    workers: StrictInt
    bin_kwh: float
    seed: StrictInt
    histogram: dict[str, StrictInt] = Field(
        ..., description='Інтервал кВт·год → кількість сесій'
    )
    total: StrictInt
    wall_s: float


class ReportRefresh(BaseModel):
    dataset: str | None = Field('small', pattern='^[a-z0-9-]{1,40}$')
    aqe: Literal['on', 'off'] | None = None
    broadcast: str | None = Field(
        None,
        description='spark.sql.autoBroadcastJoinThreshold, напр. 10m або -1',
        pattern='^-?[0-9]+[kmg]?$',
    )
    partitions: StrictInt | None = Field(None, ge=1, le=2000)
    skew_threshold: str | None = Field(None, pattern='^[0-9]+[kmg]?$')
    advisory: str | None = Field(None, pattern='^[0-9]+[kmg]?$')
    force_skew: StrictBool | None = None
    publish: StrictBool | None = Field(
        True, description='false — результат запуску не стає опублікованим звітом'
    )


class ReportJob(BaseModel):
    run: str | None = None
    state: Literal['none', 'running', 'done', 'failed', 'unknown']
    dataset: str
    options: dict[str, Any] | None = None
    seconds: float | None = None
    log: list[str] | None = Field(
        None, description='Останні рядки журналу задачі, якщо вона завершилася помилкою'
    )


class ReportStarted(BaseModel):
    job: ReportJob


class ReportRow(BaseModel):
    station_id: str
    zone: str
    hour: str = Field(..., description='Початок години, UTC')
    sessions: StrictInt
    energy_wh: StrictInt
    amount_minor: StrictInt
    minutes: StrictInt
    avg_kwh: float
    avg_minutes: float


class PublishedReport(BaseModel):
    run: str
    published_at: float = Field(..., description='Час публікації, секунди Unix')
    job_seconds: float
    options: dict[str, Any]


class Report(BaseModel):
    job: ReportJob
    report: PublishedReport | None = None
    row_count: StrictInt
    rows: list[ReportRow]


class ReportReference(BaseModel):
    dataset: str
    engine: str
    row_count: StrictInt
    rows: list[ReportRow]


class ReportDiff(BaseModel):
    """
    Порівняння за ключами (station_id, hour) — цілі точно, середні в межах допуску
    """

    report_groups: StrictInt
    reference_groups: StrictInt
    only_in_report: StrictInt
    only_in_reference: StrictInt
    mismatched_groups: StrictInt
    examples: list[dict[str, Any]]
    totals_report: dict[str, StrictInt]
    totals_reference: dict[str, StrictInt]
    average_tolerance: float
    equal: StrictBool


class ReportComparison(ReportDiff):
    dataset: str
    run: str


class ReportRun(BaseModel):
    run: str
    facts: str | None = None
    dim: str | None = None
    application: str | None = None
    options: dict[str, Any]
    job_seconds: float
    stages: list[dict[str, Any]] = Field(
        ..., description='Метрики задач кожної завершеної стадії'
    )
    plan: str = Field(..., description='Фізичний план виконаного запиту')
    comparison: ReportDiff


class BatchWindow(BaseModel):
    station_id: str
    window_start: str = Field(
        ...,
        description='Початок вікна [початок, кінець), UTC, ISO 8601 із Z і мілісекундами',
        examples=['2026-12-01T10:00:00.000Z'],
    )
    window_end: str
    avg_kw: float = Field(
        ..., description='Середнє хвилинних сум потужності постів станції, кВт'
    )
    minutes: StrictInt = Field(..., description='Скільки хвилинних сум увійшло у вікно')


class PanelWindow(BatchWindow):
    batch_id: StrictInt
    written_at: AwareDatetime
    writes: StrictInt = Field(
        ...,
        description='Скільки разів мікропакет доставив це вікно (повтор після відмови — 2)',
    )


class StreamProgress(BaseModel):
    run_id: str
    batches: StrictInt
    input_rows: StrictInt
    watermark: str | None = None
    max_event: str | None = None
    dropped_late: StrictInt
    dropped_duplicates: StrictInt


class Panel(BaseModel):
    source: str
    window: str
    progress: StreamProgress | None = None
    windows: list[PanelWindow]


class PanelBatch(BaseModel):
    source: str
    topic: str
    window: str
    watermark_minutes: StrictInt
    dedup: StrictBool
    messages_read: StrictInt
    events_counted: StrictInt
    duplicates_ignored: StrictInt
    watermark: str | None = None
    windows: list[BatchWindow]


class RegisteredGeneration(BaseModel):
    generation: StrictInt
    owner: str
    registered_at: AwareDatetime


class Coordinator(BaseModel):
    role: str = Field(..., description='Ключ ролі в etcd')
    owner: str | None = None
    generation: StrictInt | None = Field(None, description='create_revision ключа ролі')
    lease: str | None = None
    etcd: str
    registered: RegisteredGeneration | None = Field(
        None, description='Найбільше покоління, зареєстроване на ресурсі'
    )
    fencing: StrictBool


class GenerationRegistration(BaseModel):
    owner: str = Field(..., max_length=80, min_length=1)
    generation: StrictInt = Field(..., ge=1)


class GenerationRegistered(BaseModel):
    registered: StrictBool
    generation: StrictInt
    owner: str


class LimitWrite(BaseModel):
    limit_kw: StrictInt = Field(..., ge=0, le=100000)
    owner: str = Field(..., max_length=80, min_length=1)
    generation: StrictInt = Field(..., ge=1)
    op_id: str | None = Field(
        None,
        description='Ключ операції — повторна доставка повертає збережену відповідь',
        max_length=200,
    )


class LimitWritten(BaseModel):
    accepted: StrictBool
    repeated: StrictBool
    station_sum_after: StrictInt | None = None
    station_limit: StrictInt | None = None
    seq: StrictInt = Field(..., description='Номер запису в історії операцій ресурсу')


class PostLimit(BaseModel):
    post_id: str
    limit_kw: StrictInt


class Posts(BaseModel):
    station_id: str
    limit_kw: StrictInt
    posts: list[PostLimit]
    posts_sum_kw: StrictInt
    invariant_ok: StrictBool


class HistoryRecord(BaseModel):
    seq: StrictInt
    kind: Literal['register', 'write']
    op_id: str | None = None
    station_id: str | None = None
    post_id: str | None = None
    limit_kw: StrictInt | None = None
    owner: str
    generation: StrictInt
    accepted: StrictBool
    reason: str | None = None
    current_generation: StrictInt | None = None
    station_sum_after: StrictInt | None = None
    station_limit: StrictInt | None = None
    fencing: StrictBool
    at: AwareDatetime


class History(BaseModel):
    station_id: str
    count: StrictInt
    history: list[HistoryRecord]


class HistoryCheck(BaseModel):
    station_id: str
    records: StrictInt
    writes: StrictInt
    accepted_writes: StrictInt
    rejected_writes: StrictInt
    registered_generations: list[StrictInt]
    max_station_sum: StrictInt
    invariant_ok: StrictBool
    no_stale_accepted: StrictBool
    over_limit: list[dict[str, Any]]
    stale_accepted: list[dict[str, Any]]
    ok: StrictBool


class LatencyPercentiles(BaseModel):
    p50: float | None = None
    p95: float | None = None
    p99: float | None = None


class PlatformMetrics(BaseModel):
    uptime_s: float | None = None
    latency_ms: LatencyPercentiles | None = None
    in_flight: StrictInt | None = None
    responses: dict[str, StrictInt] | None = None
    queue_length: StrictInt | None = Field(None, description='Довжина обмеженої черги')
    queue_capacity: StrictInt | None = None
    workers: StrictInt | None = Field(
        None,
        description='Кількість обробників локального пулу (0 у режимі EXECUTION=ray)',
    )
    processing: StrictInt | None = Field(
        None, description='Кількість запитів в обробленні'
    )
    rejected: StrictInt | None = Field(
        None, description='Кількість відмов 429 (запит не прийнято в чергу)'
    )
    accepted: StrictInt | None = None
    finished: StrictInt | None = None
    ray_in_flight: StrictInt | None = Field(None, description='Незавершені задачі Ray')
    ray_in_flight_max: StrictInt | None = None
    ray_submitted: StrictInt | None = None
    order_violations: StrictInt | None = None
    domain_ms: dict[str, Any] | None = Field(
        None,
        description='p50/p95/p99 інтервалів запиту області за останні 5000 завершених запитів: queue_wait, processing, accept_to_final, delivery_wait',
    )
