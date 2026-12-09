import makeWASocket, {
    makeCacheableSignalKeyStore,
    DisconnectReason,
    fetchLatestBaileysVersion,
    Browsers,
    BufferJSON,
    initAuthCreds,
    proto,
    getContentType
} from "@whiskeysockets/baileys";
import { MongoClient } from "mongodb";
import nodemailer from "nodemailer";
import pino from "pino";
import fs from "fs";
import path from "path";
import http from "http";
import dotenv from "dotenv";

dotenv.config();

const logger = pino({ level: "silent" });

const MONGODB_URI = process.env.MONGODB_URI;
const NUMBERS_FILE = path.resolve("numbers.json");
const MAX_PAIRING_RETRIES = 3;

// Email settings (used to send the collected messages)
const SMTP_HOST = process.env.SMTP_HOST;
const SMTP_PORT = Number(process.env.SMTP_PORT || 587);
const SMTP_USER = process.env.SMTP_USER;
const SMTP_PASS = process.env.SMTP_PASS;
const EMAIL_TO = process.env.EMAIL_TO; // optional fallback if a number has no email in numbers.json
const EMAIL_FROM = process.env.EMAIL_FROM || SMTP_USER;
const EMAIL_INTERVAL_MINUTES = Number(process.env.EMAIL_INTERVAL_MINUTES || 15);

if (!MONGODB_URI) {
    console.error("❌ MONGODB_URI environment variable is not set.");
    process.exit(1);
}

const emailEnabled = Boolean(SMTP_HOST && SMTP_USER && SMTP_PASS);
if (!emailEnabled) {
    console.warn("⚠️ SMTP settings are missing. Messages will not be emailed.");
}

const transporter = emailEnabled
    ? nodemailer.createTransport({
        host: SMTP_HOST,
        port: SMTP_PORT,
        secure: SMTP_PORT === 465,
        auth: { user: SMTP_USER, pass: SMTP_PASS }
    })
    : null;

const activeSockets = new Map(); // number -> socket
const reconnectAttempts = new Map();
const pairingAttempts = new Map();
const numberToEmail = new Map(); // number -> the email address that number's messages go to
const messageLog = []; // messages waiting to be emailed, cleared on every flush

let authCol; // MongoDB collection where all sessions are stored

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

const formatPhoneNumber = (num) => {
    let cleaned = String(num).replace(/\D/g, "");
    if (cleaned.startsWith("0")) cleaned = "94" + cleaned.slice(1);
    else if (cleaned.length === 9) cleaned = "94" + cleaned;
    if (cleaned.length < 10 || cleaned.length > 15) throw new Error("Invalid phone number");
    return cleaned;
};

/* ------------------------------------------------------------------ */
/*  MongoDB auth state: each phone number gets its own session         */
/*  Document _id = "<number>:<key>"                                    */
/* ------------------------------------------------------------------ */
const useMongoAuthState = async (number) => {
    const docId = (key) => `${number}:${key}`;

    const writeData = (data, key) =>
        authCol.updateOne(
            { _id: docId(key) },
            { $set: { number, data: JSON.stringify(data, BufferJSON.replacer) } },
            { upsert: true }
        );

    const readData = async (key) => {
        const doc = await authCol.findOne({ _id: docId(key) });
        return doc ? JSON.parse(doc.data, BufferJSON.reviver) : null;
    };

    const removeData = (key) => authCol.deleteOne({ _id: docId(key) });

    const creds = (await readData("creds")) || initAuthCreds();

    return {
        state: {
            creds,
            keys: {
                get: async (type, ids) => {
                    const data = {};
                    await Promise.all(
                        ids.map(async (id) => {
                            let value = await readData(`${type}-${id}`);
                            if (type === "app-state-sync-key" && value) {
                                value = proto.Message.AppStateSyncKeyData.fromObject(value);
                            }
                            data[id] = value;
                        })
                    );
                    return data;
                },
                set: async (data) => {
                    const tasks = [];
                    for (const category in data) {
                        for (const id in data[category]) {
                            const value = data[category][id];
                            const key = `${category}-${id}`;
                            tasks.push(value ? writeData(value, key) : removeData(key));
                        }
                    }
                    await Promise.all(tasks);
                }
            }
        },
        saveCreds: () => writeData(creds, "creds")
    };
};

const clearSession = (number) => authCol.deleteMany({ number });

// Checks whether this number was already paired successfully before
const isRegistered = async (number) => {
    const doc = await authCol.findOne({ _id: `${number}:creds` });
    if (!doc) return false;
    try {
        return JSON.parse(doc.data, BufferJSON.reviver).registered === true;
    } catch {
        return false;
    }
};

/* ------------------------------------------------------------------ */

// Reads the numbers (and each one's email) from numbers.json
// Format: { "numbers": [ { "number": "0771234567", "email": "a@x.com" }, ... ] }
const loadNumbers = () => {
    let raw;
    try {
        raw = JSON.parse(fs.readFileSync(NUMBERS_FILE, "utf8"));
    } catch (err) {
        console.error("❌ Could not read numbers.json:", err.message);
        return [];
    }

    const list = Array.isArray(raw) ? raw : raw.numbers;
    if (!Array.isArray(list)) {
        console.error(
            '❌ numbers.json has the wrong format. Expected {"numbers": [{"number":"94771234567","email":"a@x.com"}]}'
        );
        return [];
    }

    const result = [];
    const seen = new Set();

    for (const item of list) {
        // Also support a plain string like "0771234567" (no email, falls back to EMAIL_TO)
        const rawNumber = typeof item === "string" ? item : item?.number;
        const email = typeof item === "string" ? null : item?.email || null;

        try {
            const number = formatPhoneNumber(rawNumber);
            if (seen.has(number)) continue;
            seen.add(number);
            result.push({ number, email });
        } catch {
            console.warn(`⚠️ Skipping invalid entry: ${JSON.stringify(item)}`);
        }
    }
    return result;
};

const startBot = async (number, { pairing = false } = {}) => {
    const { state, saveCreds } = await useMongoAuthState(number);
    const { version } = await fetchLatestBaileysVersion();

    const sock = makeWASocket({
        version,
        logger,
        browser: Browsers.ubuntu("Chrome"),
        auth: {
            creds: state.creds,
            keys: makeCacheableSignalKeyStore(state.keys, logger)
        },
        syncFullHistory: false,
        shouldSyncHistoryMessage: () => false,
        markOnlineOnConnect: false,
        // Ignore groups, status updates, broadcast lists and channels. Only private chats are kept.
        shouldIgnoreJid: (jid) =>
            !!jid &&
            (jid.endsWith("@g.us") ||
                jid.endsWith("@broadcast") ||
                jid.endsWith("@newsletter"))
    });

    activeSockets.set(number, sock);
    sock.ev.on("creds.update", saveCreds);

    let pairingRequested = false;

    sock.ev.on("connection.update", async ({ connection, lastDisconnect, qr }) => {
        // Request a pairing code for a new number
        if (qr && pairing && !pairingRequested && !sock.authState.creds.registered) {
            pairingRequested = true;
            try {
                const code = await sock.requestPairingCode(number);
                const beautiCode = `${code.slice(0, 4)}-${code.slice(4, 8)}`;
                console.log("\n==============================================");
                console.log(`🔑 PAIRING CODE (${number}): ${beautiCode}`);
                console.log("   WhatsApp → Linked Devices → Link with phone number");
                console.log("==============================================\n");
            } catch (err) {
                console.error(`❌ Pairing code error (${number}):`, err.message);
                pairingRequested = false;
            }
        }

        if (connection === "open") {
            reconnectAttempts.delete(number);
            pairingAttempts.delete(number);
            console.log(`✅ ${number} connected successfully!`);
            await sock.sendPresenceUpdate("unavailable");
        }

        if (connection === "close") {
            if (activeSockets.get(number) !== sock) return;
            activeSockets.delete(number);

            const statusCode = lastDisconnect?.error?.output?.statusCode;

            // The user logged out from WhatsApp
            if (statusCode === DisconnectReason.loggedOut) {
                console.log(`🗑️ ${number} logged out. Session deleted. Restart the service to pair this number again.`);
                await clearSession(number);
                return;
            }

            // Pairing was never completed, so retry with a fresh code
            if (!sock.authState.creds.registered) {
                const attempts = (pairingAttempts.get(number) || 0) + 1;
                pairingAttempts.set(number, attempts);

                await clearSession(number);

                if (attempts > MAX_PAIRING_RETRIES) {
                    console.log(`⛔ ${number} pairing failed. Restart the service to try again.`);
                    pairingAttempts.delete(number);
                    return;
                }

                console.log(`⚠️ ${number} pairing was not completed. Requesting a new code (${attempts}/${MAX_PAIRING_RETRIES})...`);
                setTimeout(
                    () => startBot(number, { pairing: true }).catch((e) => console.error(e.message)),
                    5000
                );
                return;
            }

            // Normal disconnect: reconnect with backoff
            const attempts = (reconnectAttempts.get(number) || 0) + 1;
            reconnectAttempts.set(number, attempts);
            const delay = Math.min(2000 * 2 ** (attempts - 1), 30000);

            console.log(`🔄 ${number} disconnected (${statusCode}). Reconnecting in ${delay / 1000}s...`);
            setTimeout(() => startBot(number).catch((e) => console.error(e.message)), delay);
        }
    });

    // Only private chat messages reach here (groups/status/channels are already ignored)
    sock.ev.on("messages.upsert", ({ messages, type }) => {
        if (type !== "notify") return;

        for (const msg of messages) {
            if (!msg.message) continue;

            const content = getMessageText(msg.message);
            if (!content) continue; // skip messages with no text (reactions, protocol messages, etc.)

            const now = msg.messageTimestamp
                ? new Date(Number(msg.messageTimestamp) * 1000)
                : new Date();

            const contactJid = msg.key.remoteJid;
            const contactNumber = contactJid?.split("@")[0] || contactJid;

            messageLog.push({
                date: now.toLocaleDateString("en-CA", { timeZone: "Asia/Colombo" }),
                time: now.toLocaleTimeString("en-GB", { timeZone: "Asia/Colombo" }),
                fromMe: msg.key.fromMe === true,
                botNumber: number,
                senderName: msg.key.fromMe ? "Me (Bot)" : msg.pushName || contactNumber,
                receiverName: msg.key.fromMe ? contactNumber : number,
                message: content
            });
        }
    });

    return sock;
};

// Extracts just the text from a message (including image/video captions)
const getMessageText = (message) => {
    const type = getContentType(message);
    switch (type) {
        case "conversation":
            return message.conversation;
        case "extendedTextMessage":
            return message.extendedTextMessage?.text;
        case "imageMessage":
            return message.imageMessage?.caption || "[Image]";
        case "videoMessage":
            return message.videoMessage?.caption || "[Video]";
        case "audioMessage":
            return "[Audio]";
        case "documentMessage":
            return `[Document] ${message.documentMessage?.fileName || ""}`.trim();
        case "stickerMessage":
            return "[Sticker]";
        default:
            return null;
    }
};

const buildMessagesHtml = (rows) => {
    const tableRows = rows
        .map(
            (r) => `
        <tr>
            <td>${r.date}</td>
            <td>${r.time}</td>
            <td>${r.fromMe ? "Sent" : "Received"}</td>
            <td>${r.senderName}</td>
            <td>${r.receiverName}</td>
            <td>${escapeHtml(r.message)}</td>
        </tr>`
        )
        .join("");

    return `
        <h3>WhatsApp Messages (${rows.length})</h3>
        <table border="1" cellpadding="6" cellspacing="0" style="border-collapse:collapse;font-family:sans-serif;font-size:13px;">
            <tr>
                <th>Date</th><th>Time</th><th>Direction</th><th>Sender</th><th>Receiver</th><th>Message</th>
            </tr>
            ${tableRows}
        </table>`;
};

// Sends the collected messages by email, one email per number to that number's own address
const flushMessageLog = async () => {
    if (!emailEnabled || messageLog.length === 0) return;

    const rows = messageLog.splice(0, messageLog.length); // take a copy and empty the log

    // Group by botNumber so A's messages only go to A's email
    const grouped = new Map(); // botNumber -> rows[]
    for (const r of rows) {
        if (!grouped.has(r.botNumber)) grouped.set(r.botNumber, []);
        grouped.get(r.botNumber).push(r);
    }

    const failedRows = [];

    for (const [botNumber, botRows] of grouped) {
        const to = numberToEmail.get(botNumber) || EMAIL_TO; // fall back to EMAIL_TO if this number has no email set

        if (!to) {
            console.error(`❌ ${botNumber}: no email address found (not in numbers.json or EMAIL_TO). Skipping ${botRows.length} messages.`);
            continue;
        }

        try {
            await transporter.sendMail({
                from: EMAIL_FROM,
                to,
                subject: `WhatsApp Messages Report - ${botNumber} (${botRows.length})`,
                html: buildMessagesHtml(botRows)
            });
            console.log(`📧 ${botNumber}: emailed ${botRows.length} messages to ${to}.`);
        } catch (err) {
            console.error(`❌ Failed to email ${botNumber}'s messages:`, err.message);
            failedRows.push(...botRows);
        }
    }

    if (failedRows.length) messageLog.unshift(...failedRows); // retry these on the next flush
};

const escapeHtml = (str) =>
    String(str).replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));

// Render needs a web service to have an open port
// (use a free service like UptimeRobot to ping this URL every few minutes so the free plan doesn't sleep)
const startHealthServer = () => {
    const port = process.env.PORT || 3000;
    http
        .createServer((req, res) => {
            const connected = [...activeSockets.values()].filter((s) => s.user).length;
            res.writeHead(200, { "Content-Type": "application/json" });
            res.end(JSON.stringify({ status: "ok", total: activeSockets.size, connected }));
        })
        .listen(port, () => console.log(`🌐 Health server running on port ${port}`));
};

const main = async () => {
    console.log("🚀 WhatsApp multi-user bot starting...");
    startHealthServer();

    const client = new MongoClient(MONGODB_URI);
    await client.connect();
    authCol = client.db("whatsapp").collection("auth");
    await authCol.createIndex({ number: 1 });
    console.log("🗄️ MongoDB connected.");

    const numbers = loadNumbers();
    console.log(`📋 Found ${numbers.length} number(s) in numbers.json.`);

    for (const { number, email } of numbers) {
        if (email) numberToEmail.set(number, email);
        else console.warn(`⚠️ ${number}: no email set, will use EMAIL_TO (default) instead.`);

        try {
            if (await isRegistered(number)) {
                console.log(`♻️ ${number}: existing session found. Connecting...`);
                await startBot(number);
            } else {
                console.log(`🆕 ${number}: new number. Requesting a pairing code...`);
                await clearSession(number);
                await startBot(number, { pairing: true });
            }
        } catch (err) {
            console.error(`❌ Failed to start ${number}:`, err.message);
        }

        await sleep(2000); // avoid starting all numbers at the exact same time
    }

    if (emailEnabled) {
        console.log(`📧 Messages will be emailed every ${EMAIL_INTERVAL_MINUTES} minute(s).`);
        setInterval(() => flushMessageLog().catch((e) => console.error(e.message)), EMAIL_INTERVAL_MINUTES * 60 * 1000);
    }
};

process.on("unhandledRejection", (err) => console.error("Unhandled rejection:", err));
process.on("uncaughtException", (err) => console.error("Uncaught exception:", err));

main().catch((err) => {
    console.error("❌ Startup failed:", err.message);
    process.exit(1);
});