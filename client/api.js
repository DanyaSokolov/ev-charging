// Client library of the project: one module for the web page (index.html) and the console
// client (cli.mjs, Node.js 22+). It talks to the system only through the nginx address.
//
//   - Problem Details: every error answer becomes a Problem with status and the parsed body.
//   - Unknown fields of an answer are ignored: the code reads only the fields it knows.
//   - Changing requests carry an Idempotency-Key; `mutate` repeats a request whose answer was
//     lost with the SAME key, exponential backoff with jitter, pauses not shorter than
//     Retry-After, a limit of attempts and of total time. When the result cannot be established
//     it throws UnknownResult: "результат невідомий" (О2.4).
//   - The token is kept in sessionStorage (browser): it lives until the tab is closed, is not
//     sent automatically by the browser to anyone (unlike a cookie), so a foreign site cannot
//     make an authenticated request; the price is that a script injected into this page could
//     read it, therefore the page loads no third-party scripts (О3.3).

const browser = typeof window !== "undefined";
const memory = new Map();
const store = browser
    ? window.sessionStorage
    : {getItem: (k) => memory.get(k) ?? null, setItem: (k, v) => memory.set(k, v), removeItem: (k) => memory.delete(k)};

export const config = {
    api: (browser ? window.localStorage.getItem("api") : process.env.EV_API) ?? "http://localhost:8080",
    origin: browser ? window.location.origin : (process.env.EV_ORIGIN ?? "http://localhost:8081"),
    retry: {attempts: 5, baseMs: 300, capMs: 4000, budgetMs: 20000},
};

export class Problem extends Error {
    constructor(status, body, retryAfter) {
        super(body?.title ?? `HTTP ${status}`);
        this.name = "Problem";
        this.status = status;
        this.body = body ?? {};
        this.retryAfter = retryAfter; // seconds from the Retry-After header, if the server sent it
    }

    get slug() {
        return String(this.body.type ?? "").split("/").pop();
    }

    describe() {
        const parts = [`${this.status} ${this.body.title ?? this.message}`];
        if (this.body.detail) parts.push(this.body.detail);
        for (const e of this.body.errors ?? []) parts.push(`${e.field}: ${e.message}`);
        return parts.join(" — ");
    }
}

export class UnknownResult extends Error {
    constructor(attempts, last) {
        super(`результат невідомий: ${attempts} спроб(и) не дали відповіді (${last})`);
        this.name = "UnknownResult";
        this.attempts = attempts;
    }
}

let token = store.getItem("token");
export const loggedIn = () => Boolean(token);
export const newKey = () => crypto.randomUUID();
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function setToken(value) {
    token = value;
    if (value) store.setItem("token", value);
    else store.removeItem("token");
}

// One HTTP exchange. Network failure -> TypeError of fetch (the caller decides about a retry).
export async function call(method, path, {body, idempotencyKey, headers = {}, base = config.api} = {}) {
    const reply = await fetch(base + path, {
        method,
        headers: {
            ...(body !== undefined ? {"Content-Type": "application/json"} : {}),
            ...(token ? {Authorization: `Bearer ${token}`} : {}),
            ...(idempotencyKey ? {"Idempotency-Key": idempotencyKey} : {}),
            ...headers,
        },
        body: body !== undefined ? JSON.stringify(body) : undefined,
    });
    const type = reply.headers.get("content-type") ?? "";
    const text = await reply.text();
    let data = text;
    if (type.includes("json")) {
        try {
            data = JSON.parse(text);
        } catch {
            data = {title: "Відповідь не є коректним JSON"};
        }
    }
    if (!reply.ok) {
        const retryAfter = Number(reply.headers.get("retry-after") ?? NaN);
        throw new Problem(reply.status, typeof data === "object" ? data : {title: data || reply.statusText}, retryAfter);
    }
    return {status: reply.status, headers: reply.headers, data};
}

const RETRIABLE = new Set([502, 503, 504, 429]);

function pauseMs(attempt, retryAfterS) {
    const {baseMs, capMs} = config.retry;
    const backoff = Math.min(capMs, baseMs * 2 ** (attempt - 1));
    const jitter = Math.random() * backoff; // full jitter: [0, backoff)
    return Math.max(jitter, (retryAfterS ?? 0) * 1000); // never shorter than Retry-After
}

// A changing request with retries. Every attempt uses the SAME key, so a repeat of a request
// that the server has already executed returns the saved answer instead of a second effect.
export async function mutate(method, path, {body, key = newKey(), onAttempt = () => {}} = {}) {
    const started = Date.now();
    let last = "";
    for (let attempt = 1; attempt <= config.retry.attempts; attempt++) {
        let retryAfter;
        try {
            const reply = await call(method, path, {body, idempotencyKey: key});
            onAttempt({attempt, key, outcome: `HTTP ${reply.status}`, instance: reply.headers.get("x-instance")});
            return {...reply, attempts: attempt, key};
        } catch (error) {
            const inProgress = error instanceof Problem && error.slug === "idempotency-key-in-progress";
            if (error instanceof Problem && !RETRIABLE.has(error.status) && !inProgress) {
                onAttempt({attempt, key, outcome: `HTTP ${error.status}`});
                throw error; // a final answer of the server: repeating would change nothing
            }
            last = error instanceof Problem ? `HTTP ${error.status}` : `мережа: ${error.cause?.code ?? error.message}`;
            retryAfter = error instanceof Problem ? error.retryAfter : undefined;
        }
        const wait = pauseMs(attempt, Number.isFinite(retryAfter) ? retryAfter : undefined);
        const overBudget = Date.now() - started + wait > config.retry.budgetMs;
        onAttempt({attempt, key, outcome: last, pauseMs: Math.round(wait), giveUp: attempt === config.retry.attempts || overBudget});
        if (attempt === config.retry.attempts || overBudget) throw new UnknownResult(attempt, last);
        await sleep(wait);
    }
}

// ---------------------------------------------------------------- auth

export async function login(loginName, password) {
    const {data} = await call("POST", "/v1/auth/login", {body: {login: loginName, password}});
    setToken(data.access_token);
    return me();
}

export async function logout() {
    try {
        await call("POST", "/v1/auth/logout");
    } finally {
        setToken(null);
    }
}

export const me = async () => (await call("GET", "/v1/me")).data;

// ---------------------------------------------------------------- domain

export const stations = async () => (await call("GET", "/v1/stations")).data.items;
export const connectors = async (stationId) => (await call("GET", `/v1/stations/${stationId}/connectors`)).data.items;

export const createSession = (body, options = {}) => mutate("POST", "/v1/sessions", {body, ...options});

export async function getSession(id) {
    const reply = await call("GET", `/v1/sessions/${id}`);
    return {...reply.data, etag: reply.headers.get("etag")};
}

// Reads every page of the list: follows next_cursor until it is null.
export async function allSessions(limit = 20) {
    const items = [];
    let cursor = null;
    let pages = 0;
    do {
        const query = new URLSearchParams({limit: String(limit)});
        if (cursor) query.set("cursor", cursor);
        const {data} = await call("GET", `/v1/sessions?${query}`);
        items.push(...data.items);
        cursor = data.next_cursor ?? null;
        pages += 1;
    } while (cursor);
    return {items, pages};
}

export async function setTarget(id, targetPercent, etag) {
    const reply = await call("PATCH", `/v1/sessions/${id}`, {body: {target_percent: targetPercent}, headers: {"If-Match": etag}});
    return {...reply.data, etag: reply.headers.get("etag")};
}

export const stopSession = async (id) => (await call("POST", `/v1/sessions/${id}/cancel`)).data;
export const serviceConnector = async (id, state = "service") =>
    (await call("POST", `/v1/connectors/${id}/service`, {body: {state}})).data;

// Long operation: start, then poll its state; every pause is the Retry-After of the last answer.
export async function startCharging(sessionId, {onState = () => {}, timeoutMs = 120000, key} = {}) {
    const accepted = await mutate("POST", `/v1/sessions/${sessionId}/starts`, {key});
    const location = accepted.headers.get("location");
    let pause = Number(accepted.headers.get("retry-after") ?? 2);
    let operation = accepted.data;
    onState(operation, pause);
    const deadline = Date.now() + timeoutMs;
    while (operation.status === "pending" || operation.status === "running") {
        if (Date.now() > deadline) throw new UnknownResult(0, `операція ${operation.id} досі ${operation.status}`);
        await sleep(pause * 1000);
        const reply = await call("GET", location);
        pause = Number(reply.headers.get("retry-after") ?? pause);
        if (reply.data.status !== operation.status) onState(reply.data, pause);
        operation = reply.data;
    }
    return operation;
}

// ---------------------------------------------------------------- notifications

// Feed of notifications over WebSocket with recovery (О5.3, О5.4):
//   1. subscribe first (ticket -> socket) and only BUFFER what arrives;
//   2. read the head of the feed, then the history from the last applied position up to the head;
//   3. apply the history, then the buffer; anything with position <= lastApplied is skipped.
// So an event created between the subscription and the reading of the head is seen twice
// (socket and history) and applied once, and nothing is lost. After a break the same steps run
// again from lastApplied. Deduplication never fills a gap: gaps are closed only by the history.
export class NotificationFeed {
    constructor({onNotification = () => {}, onState = () => {}, WebSocketImpl = globalThis.WebSocket, afterSubscribe, reconnectMs = 500} = {}) {
        this.reconnectMs = reconnectMs;
        this.onNotification = onNotification;
        this.onState = onState;
        this.WebSocketImpl = WebSocketImpl;
        this.afterSubscribe = afterSubscribe; // test hook: runs between the subscription and reading the head
        this.lastApplied = 0;
        this.applied = [];
        this.duplicates = 0;
        this.stopped = false;
        this.reconnects = 0;
        this.socket = null;
        this.gateway = null;
    }

    apply(item, source) {
        if (item.position <= this.lastApplied) {
            this.duplicates += 1;
            this.onState({event: "duplicate-skipped", position: item.position, source});
            return false;
        }
        this.lastApplied = item.position;
        this.applied.push(item.position);
        this.onNotification(item, source);
        return true;
    }

    async history(untilPosition) {
        let read = 0;
        while (this.lastApplied < untilPosition) {
            const {data} = await call("GET", `/v1/me/notifications?after=${this.lastApplied}&limit=50`);
            if (data.items.length === 0) break;
            for (const item of data.items) {
                if (item.position > untilPosition) return read;
                read += this.apply(item, "history") ? 1 : 0;
            }
        }
        return read;
    }

    async connectOnce() {
        const {data} = await call("POST", "/v1/ws-tickets");
        const url = config.api.replace(/^http/, "ws") + `/v1/ws?ticket=${encodeURIComponent(data.ticket)}`;
        // a browser sets Origin itself; the console client states the origin of the web client
        const socket = browser ? new this.WebSocketImpl(url) : new this.WebSocketImpl(url, {headers: {Origin: config.origin}});
        this.socket = socket;
        const buffer = [];
        let live = false;

        const closed = new Promise((resolve) => {
            socket.addEventListener("close", (event) => resolve({code: event.code, reason: event.reason}));
        });
        const opened = new Promise((resolve, reject) => {
            socket.addEventListener("error", () => reject(new Error("WebSocket: з'єднання не встановлено")));
            socket.addEventListener("message", (event) => {
                const frame = JSON.parse(event.data);
                if (frame.type === "hello") {
                    this.gateway = frame.gateway;
                    resolve();
                } else if (frame.type === "notification") {
                    if (live) this.apply(frame, "live");
                    else buffer.push(frame);
                }
            });
        });
        await Promise.race([opened, closed.then((c) => Promise.reject(new Error(`WebSocket закрито: ${c.code}`)))]);
        this.onState({event: "subscribed", gateway: this.gateway});

        if (this.afterSubscribe) await this.afterSubscribe(this);
        const head = (await call("GET", "/v1/me/notifications/head")).data.position;
        const fromHistory = await this.history(head);
        const fromBuffer = buffer.filter((frame) => this.apply(frame, "buffer")).length;
        live = true;
        this.onState({event: "live", gateway: this.gateway, head, fromHistory, buffered: buffer.length, fromBuffer, lastApplied: this.lastApplied});
        return closed;
    }

    // Runs until stop(): reconnects with a growing pause and reads what was missed.
    async run() {
        let pause = this.reconnectMs;
        while (!this.stopped) {
            try {
                const {code, reason} = await (await this.connectOnce());
                this.onState({event: "closed", code, reason});
                if (code === 1008) break; // logged out or not authorised: reconnecting would not help
                pause = this.reconnectMs;
            } catch (error) {
                if (error instanceof Problem && error.status === 401) {
                    this.onState({event: "unauthorized"});
                    break;
                }
                this.onState({event: "connect-failed", error: error.message});
                pause = Math.min(pause * 2, 5000);
            }
            if (this.stopped) break;
            this.reconnects += 1;
            await sleep(pause + Math.random() * 300);
        }
    }

    stop() {
        this.stopped = true;
        this.socket?.close(1000);
    }
}
