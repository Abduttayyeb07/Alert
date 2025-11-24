"use strict";
var __importDefault = (this && this.__importDefault) || function (mod) {
    return (mod && mod.__esModule) ? mod : { "default": mod };
};
Object.defineProperty(exports, "__esModule", { value: true });
require("dotenv/config");
const fs_1 = __importDefault(require("fs"));
const ws_1 = __importDefault(require("ws"));
// ---------- CONFIG ----------
const RPC_BASE = process.env.RPC_BASE ?? 'wss://zigchain-mainnet-rpc-sanatry-01.wickhub.cc';
const WS_URL = RPC_BASE.endsWith('/websocket') ? RPC_BASE : `${RPC_BASE}/websocket`;
const POOL_CONTRACT = process.env.POOL_CONTRACT ??
    'zig1h72z8ptvcdqvuvy2lqanupwtextjmjmktj2ejgne2padxk0z8zds48shzq';
const STZIG_DENOM = process.env.STZIG_DENOM ??
    'coin.zig109f7g2rzl2aqee7z6gffn8kfe9cpqx0mjkk7ethmx8m2hq4xpe9snmaam2.stzig';
const UZIG_DENOM = process.env.UZIG_DENOM ?? 'uzig';
const TELEGRAM_BOT_TOKEN = process.env.TELEGRAM_BOT_TOKEN;
const ALERT_COOLDOWN_MS = Number(process.env.ALERT_COOLDOWN_MS ?? 60 * 60 * 1000); // default 1h
const SUBSCRIBERS_FILE = process.env.SUBSCRIBERS_FILE ?? 'subscribers.csv';
const TELEGRAM_POLL_INTERVAL_MS = Number(process.env.TELEGRAM_POLL_INTERVAL_MS ?? 2000);
const BUY_ZIG_ZONES = [
    { min: 1.0148, max: 1.015, sizeZig: 15000, label: 'BUY_ZIG 1.0148-1.0150', orderId: 'M' },
    { min: 1.0151, max: 1.0159, sizeZig: 15000, label: 'BUY_ZIG 1.0151-1.0159', orderId: 'N' },
    { min: 1.016, max: 1.0169, sizeZig: 15000, label: 'BUY_ZIG 1.0160-1.0169', orderId: 'O' },
    { min: 1.017, max: 1.0179, sizeZig: 15000, label: 'BUY_ZIG 1.0170-1.0179', orderId: 'P' },
    { min: 1.018, max: 1.0189, sizeZig: 15000, label: 'BUY_ZIG 1.0180-1.0189', orderId: 'Q' },
    { min: 1.019, max: 1.0199, sizeZig: 25000, label: 'BUY_ZIG 1.0190-1.0199', orderId: 'R' },
    { min: 1.02, max: 1.0209, sizeZig: 25000, label: 'BUY_ZIG 1.0200-1.0209', orderId: 'S' },
    { min: 1.021, max: 1.0219, sizeZig: 25000, label: 'BUY_ZIG 1.0210-1.0219', orderId: 'T' },
    { min: 1.022, max: 1.0229, sizeZig: 25000, label: 'BUY_ZIG 1.0220-1.0229', orderId: 'U' },
    { min: 1.023, max: 1.0239, sizeZig: 25000, label: 'BUY_ZIG 1.0230-1.0239', orderId: 'V' },
];
const BUY_STZIG_ZONES = [
    { min: 1.0101, max: 1.011, sizeZig: 15000, label: 'BUY_STZIG 1.0101-1.0110', orderId: 'A' },
    { min: 1.009, max: 1.01, sizeZig: 15000, label: 'BUY_STZIG 1.0090-1.0100', orderId: 'B' },
    { min: 1.007, max: 1.008, sizeZig: 15000, label: 'BUY_STZIG 1.0070-1.0080', orderId: 'C' },
    { min: 1.006, max: 1.007, sizeZig: 15000, label: 'BUY_STZIG 1.0060-1.0070', orderId: 'D' },
    { min: 1.005, max: 1.006, sizeZig: 15000, label: 'BUY_STZIG 1.0050-1.0060', orderId: 'E' },
    { min: 1.004, max: 1.005, sizeZig: 25000, label: 'BUY_STZIG 1.0040-1.0050', orderId: 'F' },
    { min: 1.003, max: 1.004, sizeZig: 25000, label: 'BUY_STZIG 1.0030-1.0040', orderId: 'G' },
    { min: 1.002, max: 1.003, sizeZig: 25000, label: 'BUY_STZIG 1.0020-1.0030', orderId: 'H' },
    { min: 1.001, max: 1.002, sizeZig: 25000, label: 'BUY_STZIG 1.0010-1.0020', orderId: 'I' },
    { min: 1.0, max: 1.001, sizeZig: 25000, label: 'BUY_STZIG 1.0000-1.0010', orderId: 'J' },
    { min: 0.99, max: 0.999, sizeZig: 50000, label: 'BUY_STZIG 0.9900-0.9990', orderId: 'K' },
    { min: 0.98, max: 0.99, sizeZig: 50000, label: 'BUY_STZIG 0.9800-0.9900', orderId: 'L' },
];
// Watch swap events from this pool contract
const QUERY = `tm.event='Tx' AND wasm._contract_address='${POOL_CONTRACT}' AND wasm.action='swap'`;
// ---------- UTIL ----------
function b64ToStr(b64) {
    try {
        return Buffer.from(b64, 'base64').toString('utf8');
    }
    catch {
        return b64;
    }
}
function looksBase64(s) {
    return /^[A-Za-z0-9+/=]+$/.test(s) && !s.includes(':') && s.length % 4 === 0;
}
// Parse "denomA:amountA,denomB:amountB"
function parseReserves(resStr) {
    const out = {};
    for (const part of resStr.split(',')) {
        const [denom, amt] = part.split(':');
        if (!denom || !amt)
            continue;
        out[denom.trim()] = BigInt(amt.trim());
    }
    return out;
}
// Compute numer/denom as a float
function divide(numer, denom, scale = 1000000n) {
    if (denom === 0n)
        return NaN;
    return Number((numer * scale) / denom) / Number(scale);
}
// Extract "wasm.reserves" attribute from multiple Tendermint shapes
function extractReservesFromMsg(msg) {
    // Shape 1: result.events (Tendermint WS plain)
    const events = msg?.result?.events;
    if (events && typeof events === 'object') {
        const vals = events['wasm.reserves'];
        if (vals && vals.length) {
            const raw = vals[vals.length - 1];
            return looksBase64(raw) ? b64ToStr(raw) : raw;
        }
    }
    // Shape 2: result.data.value.TxResult.result.events (attributes base64)
    const evArr = msg?.result?.data?.value?.TxResult?.result?.events;
    if (Array.isArray(evArr)) {
        for (const ev of evArr) {
            if (ev?.type === 'wasm' && Array.isArray(ev.attributes)) {
                for (const attr of ev.attributes) {
                    const k = b64ToStr(attr.key ?? '');
                    const v = b64ToStr(attr.value ?? '');
                    if (k === 'reserves')
                        return v;
                }
            }
        }
    }
    return undefined;
}
const lastAlertAt = {};
const subscribers = new Set();
let telegramOffset = 0;
let pollTimer;
let pollInFlight = false;
let pollingStoppedForConflict = false;
class TendermintWS {
    constructor(url) {
        this.url = url;
        this.nextId = 1;
        this.connected = false;
        this.pending = new Map();
    }
    start() {
        this.connect();
    }
    connect() {
        this.ws = new ws_1.default(this.url);
        this.ws.on('open', () => this.onOpen());
        this.ws.on('message', (data) => this.onMessage(data));
        this.ws.on('error', (err) => this.onError(err));
        this.ws.on('close', () => this.onClose());
    }
    onOpen() {
        this.connected = true;
        console.log('Connected:', this.url);
        this.subscribe(QUERY);
        this.startHeartbeat();
    }
    onMessage(data) {
        let msg;
        try {
            msg = JSON.parse(data.toString());
        }
        catch {
            return;
        }
        if (msg.id && this.pending.has(String(msg.id))) {
            this.pending.delete(String(msg.id));
        }
        const reservesStr = extractReservesFromMsg(msg);
        if (reservesStr) {
            this.handleReserves(reservesStr);
        }
    }
    onError(err) {
        console.error('WS error:', err?.message || err);
    }
    onClose() {
        this.connected = false;
        this.stopHeartbeat();
        console.log('Disconnected. Reconnecting in 2s...');
        clearTimeout(this.reconnectTimer);
        this.reconnectTimer = setTimeout(() => this.connect(), 2000);
    }
    send(obj, description = 'request') {
        if (!this.ws || this.ws.readyState !== ws_1.default.OPEN)
            return;
        const id = String(this.nextId++);
        const payload = { jsonrpc: '2.0', id, ...obj };
        this.ws.send(JSON.stringify(payload));
        this.pending.set(id, { id, description, sentAt: Date.now() });
    }
    subscribe(query) {
        console.log('Subscribing:', query);
        this.send({ method: 'subscribe', params: { query } }, 'subscribe');
    }
    startHeartbeat() {
        this.pingTimer = setInterval(() => {
            if (!this.connected)
                return;
            this.send({ method: 'subscribe', params: { query: "tm.event='NewBlock'" } }, 'heartbeat');
            const now = Date.now();
            for (const [id, p] of this.pending) {
                if (now - p.sentAt > 10000)
                    this.pending.delete(id);
            }
        }, 15000);
    }
    stopHeartbeat() {
        clearInterval(this.pingTimer);
    }
    handleReserves(reservesStr) {
        try {
            const parsed = parseReserves(reservesStr);
            const stzigAmt = parsed[STZIG_DENOM] ??
                parsed['stzig'] ??
                Object.entries(parsed).find(([k]) => k.endsWith('.stzig'))?.[1];
            const uzigAmt = parsed[UZIG_DENOM] ?? parsed['uzig'];
            if (stzigAmt === undefined || uzigAmt === undefined) {
                console.log('Reserves (unparsed):', reservesStr);
                return;
            }
            // Price is uzig per 1 stzig
            const priceUzigPerStzig = divide(uzigAmt, stzigAmt);
            console.log(`[swap] price (uzig/stzig)=${priceUzigPerStzig.toFixed(6)}`);
            this.checkZones(priceUzigPerStzig);
        }
        catch (e) {
            console.error('Parse error:', e, 'raw=', reservesStr);
        }
    }
    checkZones(price) {
        if (!isFinite(price))
            return;
        const matches = [...BUY_ZIG_ZONES, ...BUY_STZIG_ZONES].filter((z) => price >= z.min && price <= z.max);
        if (!matches.length)
            return;
        for (const zone of matches) {
            const last = lastAlertAt[zone.orderId] ?? 0;
            const now = Date.now();
            if (now - last < ALERT_COOLDOWN_MS)
                continue;
            lastAlertAt[zone.orderId] = now;
            const zoneName = zone.label.split(' ')[0];
            const text = `📢 Price Alert
Current rate (STZIG → UZIG): ${price.toFixed(6)} UZIG per STZIG

📍 Zone Reached
The price has entered the ${zoneName} zone (${zone.min.toFixed(4)} – ${zone.max.toFixed(4)}).`;
            sendTelegram(Array.from(subscribers), text).catch((err) => console.error('Telegram send failed:', err));
        }
    }
}
// ---------- RUN ----------
console.log('RPC WS:', WS_URL);
console.log('POOL:', POOL_CONTRACT);
console.log('DENOMS:', { STZIG_DENOM, UZIG_DENOM });
loadSubscribers();
new TendermintWS(WS_URL).start();
startTelegramPolling();
async function sendTelegram(chatIds, text, opts = {}) {
    if (!TELEGRAM_BOT_TOKEN) {
        console.log('Telegram token not set; alert:', text);
        return;
    }
    if (!chatIds.length) {
        console.log('No subscribers; alert:', text);
        return;
    }
    const fetchFn = globalThis.fetch;
    const url = `https://api.telegram.org/bot${TELEGRAM_BOT_TOKEN}/sendMessage`;
    await Promise.all(chatIds.map(async (chatId) => {
        const replyMarkup = opts.withMenu
            ? {
                keyboard: [
                    [{ text: '/start' }, { text: '/stop' }],
                ],
                resize_keyboard: true,
                one_time_keyboard: false,
            }
            : undefined;
        const res = await fetchFn(url, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
                chat_id: chatId,
                text,
                disable_web_page_preview: true,
                reply_markup: replyMarkup,
            }),
        });
        if (!res.ok) {
            const body = await res.text();
            throw new Error(`Telegram error ${res.status}: ${body}`);
        }
    }));
}
function loadSubscribers() {
    if (!fs_1.default.existsSync(SUBSCRIBERS_FILE))
        return;
    const lines = fs_1.default.readFileSync(SUBSCRIBERS_FILE, 'utf8').split(/\r?\n/);
    lines
        .map((l) => l.trim())
        .filter((l) => l.length > 0)
        .forEach((id) => subscribers.add(id));
    console.log(`Loaded subscribers: ${subscribers.size}`);
}
function persistSubscribers() {
    fs_1.default.writeFileSync(SUBSCRIBERS_FILE, Array.from(subscribers).join('\n'), 'utf8');
}
function addSubscriber(chatId) {
    if (!subscribers.has(chatId)) {
        subscribers.add(chatId);
        persistSubscribers();
        console.log('Added subscriber', chatId);
    }
}
function removeSubscriber(chatId) {
    if (subscribers.delete(chatId)) {
        persistSubscribers();
        console.log('Removed subscriber', chatId);
    }
}
async function startTelegramPolling() {
    if (!TELEGRAM_BOT_TOKEN) {
        console.log('Telegram token not set; polling disabled.');
        return;
    }
    console.log('Starting Telegram polling for /start and /stop');
    schedulePoll();
}
function handlePollError(err) {
    const msg = err instanceof Error ? err.message : String(err);
    // Telegram returns 409 if another getUpdates is active. Stop spamming logs.
    if (msg.includes('409') && msg.includes('Conflict')) {
        if (!pollingStoppedForConflict) {
            pollingStoppedForConflict = true;
            if (pollTimer) {
                clearTimeout(pollTimer);
                pollTimer = undefined;
            }
            console.error('Telegram polling stopped: another getUpdates is running (409 conflict). Run only one bot instance at a time.');
        }
        return;
    }
    console.error('pollTelegram error', err);
}
function schedulePoll() {
    if (pollingStoppedForConflict)
        return;
    pollTimer = setTimeout(async () => {
        if (pollInFlight) {
            schedulePoll();
            return;
        }
        pollInFlight = true;
        try {
            await pollTelegram();
        }
        catch (err) {
            handlePollError(err);
        }
        finally {
            pollInFlight = false;
            schedulePoll();
        }
    }, TELEGRAM_POLL_INTERVAL_MS);
}
async function pollTelegram() {
    const fetchFn = globalThis.fetch;
    const url = `https://api.telegram.org/bot${TELEGRAM_BOT_TOKEN}/getUpdates`;
    const res = await fetchFn(url, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ offset: telegramOffset + 1, timeout: 0 }),
    });
    if (!res.ok) {
        const body = await res.text();
        throw new Error(`getUpdates error ${res.status}: ${body}`);
    }
    const data = await res.json();
    if (!data?.result)
        return;
    for (const update of data.result) {
        telegramOffset = Math.max(telegramOffset, update.update_id ?? 0);
        const msg = update.message;
        if (!msg?.text || !msg?.chat?.id)
            continue;
        const chatId = String(msg.chat.id);
        const text = msg.text.trim();
        if (text.startsWith('/start')) {
            addSubscriber(chatId);
            await sendTelegram([chatId], 'Subscribed to price alerts. Use the buttons below to manage alerts.', { withMenu: true });
        }
        else if (text.startsWith('/stop')) {
            removeSubscriber(chatId);
            await sendTelegram([chatId], 'Unsubscribed from price alerts. Use /start to subscribe again.', { withMenu: true });
        }
    }
}
