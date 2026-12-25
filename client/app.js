// Web page logic: scenarios of О1.7, О2.4, О3.4, О4.5 and О5.4 on top of api.js.
import * as api from "./api.js";

const $ = (id) => document.getElementById(id);
const money = (m) => (m ? `${(m.amount_minor / 100).toFixed(2)} ${m.currency}` : "—");
let feed = null;

function log(text, kind = "") {
    const line = document.createElement("div");
    line.className = kind;
    line.textContent = `${new Date().toLocaleTimeString("uk-UA")}  ${text}`;
    $("log").prepend(line);
}

function show(target, text, kind = "") {
    target.className = kind;
    target.textContent = text;
}

// One place that turns any failure into a message for the user.
function explain(error) {
    if (error instanceof api.Problem) return error.describe();
    if (error instanceof api.UnknownResult) return `Результат невідомий: сервер не відповів (${error.attempts} спроб). Перевірте список сесій.`;
    return `Немає зв'язку із сервером: ${error.message}`;
}

async function guarded(target, action) {
    try {
        await action();
    } catch (error) {
        show(target, explain(error), "problem");
        log(explain(error), "problem");
        if (error instanceof api.Problem && error.status === 401) await signedOut();
    }
}

function cell(text) {
    const td = document.createElement("td");
    td.textContent = text ?? "—";
    return td;
}

function button(text, onClick) {
    const b = document.createElement("button");
    b.textContent = text;
    b.onclick = onClick;
    return b;
}

async function loadStations() {
    const items = await api.stations();
    const body = $("stations").tBodies[0];
    body.replaceChildren();
    const select = $("session-form").station;
    const chosen = select.value;
    select.replaceChildren();
    for (const s of items) {
        const row = body.insertRow();
        const load = s.load_kw == null ? "—" : `${s.load_kw.toFixed(1)} кВт`; // live load from the DPC stream panel
        row.append(cell(s.id), cell(s.address), cell(`${s.free_kw} з ${s.limit_kw} кВт`), cell(load),
            cell(`${s.connectors_available} з ${s.connectors}`), cell(money(s.price)));
        select.add(new Option(`${s.id} — ${s.address}`, s.id));
    }
    if (chosen) select.value = chosen;
    await loadConnectors();
}

async function loadConnectors() {
    const form = $("session-form");
    const list = await api.connectors(form.station.value);
    form.connector.replaceChildren(new Option("будь-який вільний", ""));
    for (const c of list) {
        const option = new Option(`${c.id} (до ${c.max_kw} кВт, ${c.status})`, c.id);
        option.disabled = c.status !== "available";
        form.connector.add(option);
    }
}

async function loadSessions() {
    const {items, pages} = await api.allSessions(20);
    $("pages").textContent = `${items.length} записів, прочитано сторінок: ${pages}`;
    const body = $("sessions").tBodies[0];
    body.replaceChildren();
    for (const s of items) {
        const row = body.insertRow();
        const actions = document.createElement("td");
        if (s.status === "held") actions.append(button("Запустити", () => start(s.id)));
        if (s.status === "held" || s.status === "charging") {
            actions.append(button(s.status === "held" ? "Скасувати" : "Зупинити", () => stop(s.id)),
                button("Ціль %", () => target(s.id)));
        }
        row.append(cell(s.id), cell(s.connector_id), cell(s.kw), cell(s.status), cell(s.target_percent),
            cell(s.energy_kwh), cell(money(s.cost)), actions);
    }
}

const result = () => $("session-result");

async function start(id) {
    await guarded(result(), async () => {
        show(result(), "Команду запуску надіслано…");
        const operation = await api.startCharging(id, {
            onState: (op, pause) => {
                show(result(), `Операція ${op.id}: ${op.status}; наступна перевірка через ${pause} с`);
                log(`операція ${op.id}: ${op.status}`);
            },
        });
        if (operation.status === "succeeded") show(result(), "Заряджання почалося.", "ok");
        else show(result(), `Запуск не вдався: ${operation.result?.reason ?? "причину не вказано"}`, "problem");
        await Promise.all([loadSessions(), loadStations()]);
    });
}

async function stop(id) {
    await guarded(result(), async () => {
        const s = await api.stopSession(id);
        show(result(), s.status === "finished"
            ? `Сесію завершено: ${s.energy_kwh} кВт·год, ${money(s.cost)}.` : `Сесію скасовано (${s.status}).`, "ok");
        await Promise.all([loadSessions(), loadStations()]);
    });
}

async function target(id) {
    const value = Number(prompt("Цільовий заряд, % (1–100)", "80"));
    if (!value) return;
    await guarded(result(), async () => {
        const current = await api.getSession(id); // the ETag of the version the user sees
        const updated = await api.setTarget(id, value, current.etag);
        show(result(), `Цільовий заряд ${updated.target_percent} % (версія ${updated.version}).`, "ok");
        await loadSessions();
    });
}

function startFeed() {
    feed = new api.NotificationFeed({
        onNotification: (n, source) => {
            const item = document.createElement("li");
            const details = n.payload.reason ?? (n.payload.cost ? `${n.payload.energy_kwh} кВт·год, ${money(n.payload.cost)}` : "");
            item.textContent = `№${n.position} · ${n.payload.text ?? n.kind}${details ? " — " + details : ""} (${source === "live" ? "наживо" : "з історії"})`;
            $("feed").prepend(item);
            if (source === "live") loadSessions().catch(() => {});
        },
        onState: (s) => {
            if (s.event === "live") $("channel").textContent = `канал сповіщень: ${s.gateway}, позиція ${s.lastApplied}`;
            if (s.event === "closed") $("channel").textContent = `канал сповіщень: закрито (${s.code}), перепідключення…`;
            if (s.event === "connect-failed") $("channel").textContent = "канал сповіщень: немає з'єднання, повтор…";
            log(`сповіщення: ${JSON.stringify(s)}`);
        },
    });
    feed.run();
}

async function signedIn() {
    const who = await api.me();
    $("who").textContent = `${who.name} (${who.login}), роль: ${who.role}`;
    $("login-box").hidden = true;
    $("user-box").hidden = false;
    $("app").hidden = false;
    $("feed").replaceChildren();
    await Promise.all([loadStations(), loadSessions()]);
    startFeed();
}

async function signedOut() {
    feed?.stop();
    feed = null;
    $("login-box").hidden = false;
    $("user-box").hidden = true;
    $("app").hidden = true;
}

$("api").textContent = api.config.api;

$("login-form").onsubmit = (event) => {
    event.preventDefault();
    const form = event.target;
    guarded($("log"), async () => {
        await api.login(form.login.value, form.password.value);
        form.password.value = "";
        log("вхід виконано", "ok");
        await signedIn();
    });
};

$("logout").onclick = () => guarded($("log"), async () => {
    await api.logout(); // the server destroys the login and closes the WebSocket with code 1008
    log("вихід виконано", "ok");
    await signedOut();
});

$("session-form").station.onchange = () => guarded(result(), loadConnectors);

$("session-form").onsubmit = (event) => {
    event.preventDefault();
    const form = event.target;
    const kw = Number(form.kw.value);
    const body = form.connector.value ? {connector_id: form.connector.value, kw} : {station_id: form.station.value, kw};
    guarded(result(), async () => {
        show(result(), "Надсилаю запит…");
        const created = await api.createSession(body, {
            onAttempt: (a) => log(`спроба ${a.attempt}, ключ ${a.key}: ${a.outcome}${a.pauseMs ? `, пауза ${a.pauseMs} мс` : ""}`),
        });
        const s = created.data;
        show(result(), `Сесію ${s.id} створено: пост ${s.connector_id}, ${s.kw} кВт. Під'єднайтеся до ${new Date(s.expires_at).toLocaleTimeString("uk-UA")}.`, "ok");
        await Promise.all([loadSessions(), loadStations()]);
    });
};

$("refresh").onclick = () => guarded(result(), () => Promise.all([loadSessions(), loadStations()]));

$("foreign-form").onsubmit = (event) => {
    event.preventDefault();
    guarded($("access-result"), async () => {
        const s = await api.getSession(event.target.id.value.trim());
        show($("access-result"), `Сесія ${s.id}: ${s.status}, ${s.kw} кВт (це ваша сесія).`, "ok");
    });
};

$("staff-form").onsubmit = (event) => {
    event.preventDefault();
    const form = event.target;
    guarded($("access-result"), async () => {
        const c = await api.serviceConnector(form.connector.value.trim(), form.state.value);
        show($("access-result"), `Пост ${c.id}: стан ${c.status}.`, "ok");
        await loadStations();
    });
};

if (api.loggedIn()) signedIn().catch(signedOut);
