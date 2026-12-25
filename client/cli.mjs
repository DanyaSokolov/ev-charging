#!/usr/bin/env node
// Console client (Node.js 22+): the same library as the web page, without a browser.
//   EV_API=http://localhost:8080 node client/cli.mjs <scenario> [args]
// Scenarios:
//   main      login, stations, start a session (main operation), all pages of the list, an error
//   retry     main operation with retries and one key (arm a fault or stop an instance meanwhile)
//   unknown   main operation against an address where nobody answers -> "результат невідомий"
//   access    login/logout, a foreign session, a staff function without the role
//   async     start charging: 202, polling by Retry-After, the final result or the reason
//   feed      notifications over WebSocket: history, live, reconnect; --seconds N
//             [--reconnect-ms N] [--pause-after-subscribe S]  (hooks for the experiments)
import * as api from "./api.js";

const [scenario = "main", ...args] = process.argv.slice(2);
const flag = (name, fallback) => {
    const index = args.indexOf(`--${name}`);
    return index >= 0 ? args[index + 1] : fallback;
};
const out = (...parts) => console.log(...parts);
const money = (m) => (m ? `${(m.amount_minor / 100).toFixed(2)} ${m.currency}` : "—");
const user = flag("user", "driver1");
const password = flag("password", `${user}-pass`);

function showProblem(error) {
    if (error instanceof api.Problem) out(`  помилка (Problem Details): ${error.describe()} [type=${error.body.type}]`);
    else if (error instanceof api.UnknownResult) out(`  ${error.message}`);
    else out(`  помилка: ${error.message}`);
}

const attemptLog = (a) =>
    out(`  спроба ${a.attempt}: ключ ${a.key.slice(0, 8)}…, ${a.outcome}` +
        (a.instance ? `, відповів ${a.instance}` : "") +
        (a.pauseMs !== undefined && !a.giveUp ? `, пауза ${a.pauseMs} мс` : "") + (a.giveUp ? ", спроби вичерпано" : ""));

async function signIn() {
    const who = await api.login(user, password);
    out(`Вхід: ${who.name} (${who.login}), роль ${who.role}`);
    return who;
}

const scenarios = {
    async main() {
        await signIn();
        out("Станції:");
        for (const s of await api.stations()) {
            out(`  ${s.id}: ${s.address}; вільно ${s.free_kw} з ${s.limit_kw} кВт; постів вільно ${s.connectors_available}/${s.connectors}; ${money(s.price)}/кВт·год`);
        }
        const body = flag("connector") ? {connector_id: flag("connector"), kw: Number(flag("kw", 30))}
            : {station_id: flag("station", "st-demo"), kw: Number(flag("kw", 11))};
        out(`Головна операція: POST /v1/sessions ${JSON.stringify(body)}`);
        const created = await api.createSession(body, {onAttempt: attemptLog});
        const s = created.data;
        out(`  створено (HTTP ${created.status}): сесія ${s.id}, пост ${s.connector_id}, ${s.kw} кВт, стан ${s.status}, під'єднатися до ${s.expires_at}`);
        const list = await api.allSessions(Number(flag("limit", 3)));
        out(`Мої сесії: ${list.items.length} у ${list.pages} сторінках; перші: ${list.items.slice(0, 3).map((x) => `${x.id.slice(0, 8)}…/${x.status}`).join(", ")}`);
        out("Запит, який сервер має відхилити (потужність більша за можливості поста):");
        try {
            await api.createSession({connector_id: "c-one", kw: 300});
        } catch (error) {
            showProblem(error);
        }
        out("Запит на неіснуючий пост:");
        try {
            await api.createSession({connector_id: "no-such-connector", kw: 30});
        } catch (error) {
            showProblem(error);
        }
    },

    async retry() {
        await signIn();
        const body = {station_id: flag("station", "st-demo"), kw: 11};
        out(`Головна операція з повторами: ${JSON.stringify(body)}`);
        try {
            const created = await api.createSession(body, {onAttempt: attemptLog});
            out(`  результат: HTTP ${created.status} за ${created.attempts} спроб(и), сесія ${created.data.id}, ` +
                `Idempotency-Replayed=${created.headers.get("idempotency-replayed") ?? "—"}`);
            out(`RESULT ${JSON.stringify({id: created.data.id, attempts: created.attempts, key: created.key})}`);
        } catch (error) {
            showProblem(error);
        }
    },

    async unknown() {
        await signIn();
        api.config.api = flag("dead", "http://localhost:9"); // nobody listens there
        api.config.retry = {attempts: 4, baseMs: 200, capMs: 1500, budgetMs: 8000};
        out(`Головна операція на адресу ${api.config.api}, де ніхто не відповідає:`);
        try {
            await api.createSession({station_id: "st-demo", kw: 11}, {onAttempt: attemptLog});
        } catch (error) {
            showProblem(error);
        }
    },

    async access() {
        await signIn();
        const foreign = flag("foreign");
        out(`Спроба отримати чужу сесію ${foreign}:`);
        try {
            await api.getSession(foreign);
            out("  ПОМИЛКА: чужий об'єкт прочитано");
        } catch (error) {
            showProblem(error);
        }
        out("Спроба отримати сесію, якої немає:");
        try {
            await api.getSession("00000000-0000-0000-0000-000000000000");
        } catch (error) {
            showProblem(error);
        }
        out("Спроба виконати функцію персоналу (вивести пост на обслуговування) без ролі staff:");
        try {
            await api.serviceConnector("c-service-demo");
            out("  ПОМИЛКА: дію виконано");
        } catch (error) {
            showProblem(error);
        }
        await api.logout();
        out("Вихід виконано. Запит зі старим токеном:");
        try {
            await api.me();
        } catch (error) {
            showProblem(error);
        }
    },

    async async() {
        await signIn();
        const created = await api.createSession({station_id: flag("station", "st-demo"), kw: 11});
        out(`Сесія ${created.data.id} (${created.data.status}). Запуск заряджання: POST /v1/sessions/{id}/starts`);
        const started = Date.now();
        const operation = await api.startCharging(created.data.id, {
            onState: (op, pause) => out(`  +${((Date.now() - started) / 1000).toFixed(1)} с: операція ${op.id.slice(0, 8)}… ${op.status} (версія ${op.version}), наступне опитування через ${pause} с`),
        });
        if (operation.status === "succeeded") {
            const session = await api.getSession(created.data.id);
            out(`  результат: заряджання почалося (ефект ${operation.result.effect_id}), стан сесії ${session.status}`);
            const stopped = await api.stopSession(created.data.id);
            out(`  зупинено: ${stopped.energy_kwh} кВт·год, ${money(stopped.cost)} (${stopped.pricing})`);
        } else {
            out(`  запуск не вдався: ${operation.result.reason}`);
            await api.stopSession(created.data.id);
        }
        out(`RESULT ${JSON.stringify({operation: operation.id, status: operation.status})}`);
    },

    async feed() {
        await signIn();
        const seconds = Number(flag("seconds", 30));
        const feed = new api.NotificationFeed({
            onNotification: (n, source) => out(`  [${source}] №${n.position} ${n.kind}: ${n.payload.text ?? ""} ${n.payload.reason ?? ""}`.trimEnd()),
            onState: (s) => out(`  стан каналу: ${JSON.stringify(s)}`),
            reconnectMs: Number(flag("reconnect-ms", 500)),
            // test hook: wait between the subscription and reading the head (the race of О5.3)
            afterSubscribe: flag("pause-after-subscribe")
                ? () => new Promise((resolve) => setTimeout(resolve, Number(flag("pause-after-subscribe")) * 1000)) : undefined,
        });
        const running = feed.run();
        setTimeout(() => feed.stop(), seconds * 1000);
        await running;
        const gaps = feed.applied.some((p, i) => i > 0 && p !== feed.applied[i - 1] + 1);
        out(`RESULT ${JSON.stringify({applied: feed.applied, duplicatesSkipped: feed.duplicates, reconnects: feed.reconnects, gaps})}`);
    },
};

if (!scenarios[scenario]) {
    out(`Невідомий сценарій «${scenario}». Доступні: ${Object.keys(scenarios).join(", ")}`);
    process.exit(2);
}
try {
    await scenarios[scenario]();
} catch (error) {
    showProblem(error);
    process.exit(1);
}
