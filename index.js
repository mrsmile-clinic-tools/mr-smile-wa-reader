'use strict';
// Read-only listener for ONE public WhatsApp channel. It never sends messages.
// Config (env): BRIDGE_URL, BRIDGE_KEY (secret), CHANNEL_JID, CHANNEL_INVITE, PORT, SELF_URL (optional public URL, for keep-alive).
const http = require('http');
const crypto = require('crypto');
const QRCode = require('qrcode');
const pino = require('pino');
const B = require('@whiskeysockets/baileys');
const { default: makeWASocket, DisconnectReason, fetchLatestBaileysVersion, Browsers, BufferJSON, initAuthCreds, proto } = B;

const BRIDGE_URL = process.env.BRIDGE_URL;
const BRIDGE_KEY = process.env.BRIDGE_KEY;
const INVITE = process.env.CHANNEL_INVITE || '0029Vb17df9BPzjRzhVcT43j';
let CHANNEL_JID = process.env.CHANNEL_JID || '';
const PORT = Number(process.env.PORT || 3000);
const SELF_URL = process.env.SELF_URL || '';
if (!BRIDGE_URL || !BRIDGE_KEY) { console.error('missing BRIDGE_URL/BRIDGE_KEY'); process.exit(1); }
const QR_PATH = '/qr/' + crypto.createHash('sha256').update(BRIDGE_KEY).digest('hex').slice(0, 24);
const log = (...a) => console.log(new Date().toISOString(), ...a.map(x => typeof x === 'string' ? x : JSON.stringify(x)));

async function bridge(body, tries = 3) {
  let last;
  for (let i = 0; i < tries; i++) {
    try {
      const r = await fetch(BRIDGE_URL, { method: 'POST', headers: { 'content-type': 'application/json', 'x-key': BRIDGE_KEY }, body: JSON.stringify(body), signal: AbortSignal.timeout(30000) });
      if (!r.ok) throw new Error('bridge http ' + r.status);
      return await r.json();
    } catch (e) { last = e; await new Promise(r => setTimeout(r, 1500 * (i + 1))); }
  }
  throw last;
}
const setStatus = (state, detail = '') => bridge({ op: 'status', state, detail }, 2).catch(e => log('status err', String(e)));

// ---- Baileys auth state stored in Firestore through the bridge ----
async function useBridgeAuthState() {
  const { files } = await bridge({ op: 'sessGetAll' });
  const mem = new Map(Object.entries(files || {}));
  const dirty = new Map();
  let timer = null;
  const flush = async () => {
    timer = null;
    const batch = Object.fromEntries(dirty); dirty.clear();
    if (!Object.keys(batch).length) return;
    try { await bridge({ op: 'sessPut', files: batch }); } catch (e) { log('sess flush err', String(e)); for (const [k, v] of Object.entries(batch)) if (!dirty.has(k)) dirty.set(k, v); timer = setTimeout(flush, 15000); }
  };
  const put = (name, val) => { name = name.replace(/\//g, '__').replace(/:/g, '-'); if (val === null) mem.delete(name); else mem.set(name, val); dirty.set(name, val); if (!timer) timer = setTimeout(flush, 2000); };
  const read = (name) => { const v = mem.get(name.replace(/\//g, '__').replace(/:/g, '-')); return v ? JSON.parse(v, BufferJSON.reviver) : null; };
  const creds = read('creds.json') || initAuthCreds();
  return {
    state: {
      creds,
      keys: {
        get: async (type, ids) => {
          const data = {};
          for (const id of ids) { let v = read(`${type}-${id}.json`); if (type === 'app-state-sync-key' && v) v = proto.Message.AppStateSyncKeyData.fromObject(v); data[id] = v; }
          return data;
        },
        set: async (data) => {
          for (const cat of Object.keys(data)) for (const id of Object.keys(data[cat])) { const v = data[cat][id]; put(`${cat}-${id}.json`, v ? JSON.stringify(v, BufferJSON.replacer) : null); }
        }
      }
    },
    saveCreds: async () => { put('creds.json', JSON.stringify(creds, BufferJSON.replacer)); },
    clearAll: async () => { const all = {}; for (const k of mem.keys()) all[k] = null; mem.clear(); await bridge({ op: 'sessPut', files: all }); },
    flushNow: flush,
    hasLogin: () => !!creds.registered || !!creds.me
  };
}

// ---- state ----
let qrPng = null, lastState = 'starting', connectedAt = 0, lastPostAt = 0, postsSeen = 0, sock = null, backoff = 2000, stopping = false, auth = null;
const queue = [];

function postText(m) {
  const x = m.message || {};
  const t = x.conversation || x.extendedTextMessage?.text || x.imageMessage?.caption || x.videoMessage?.caption || x.documentMessage?.caption || x.documentWithCaptionMessage?.message?.documentMessage?.caption || '';
  return String(t).replace(/\s+/g, ' ').trim();
}
async function drain() {
  if (!queue.length) return;
  const items = queue.splice(0, 20);
  try { await bridge({ op: 'posts', items }); log('posted', items.length); }
  catch (e) { log('post err', String(e)); queue.unshift(...items); }
}
setInterval(drain, 5000);

async function subscribe() {
  if (!sock || !CHANNEL_JID) return;
  try { await sock.subscribeNewsletterUpdates(CHANNEL_JID); } catch (e) { log('subscribe err', String(e)); }
}
setInterval(subscribe, 5 * 60 * 1000);
setInterval(() => { if (lastState === 'connected') setStatus('connected', `posts_seen=${postsSeen}`); }, 5 * 60 * 1000);

async function start() {
  if (stopping) return;
  try { auth = auth || await useBridgeAuthState(); } catch (e) { log('auth load err', String(e)); setTimeout(start, 10000); return; }
  const { version } = await fetchLatestBaileysVersion();
  sock = makeWASocket({ version, auth: auth.state, logger: pino({ level: 'silent' }), browser: Browsers.macOS('Chrome'), markOnlineOnConnect: false, syncFullHistory: false, getMessage: async () => undefined });
  sock.ev.on('creds.update', auth.saveCreds);
  sock.ev.on('messages.upsert', (m) => {
    for (const x of m.messages || []) {
      const jid = x.key?.remoteJid || '';
      if (!jid.endsWith('@newsletter')) continue;
      if (CHANNEL_JID && jid !== CHANNEL_JID) continue;
      const text = postText(x);
      postsSeen++;
      if (text.length < 3) { log('post without text skipped'); continue; }
      const ts = Number(x.messageTimestamp?.low ?? x.messageTimestamp) || 0;
      const at = ts > 1e9 ? ts * 1000 : Date.now();
      queue.push({ id: String(x.key.id || x.key.server_id || ''), text, at });
      lastPostAt = Date.now(); log('LIVE-POST queued', text.slice(0, 60));
      drain();
    }
  });
  sock.ev.on('connection.update', async (u) => {
    const { connection, lastDisconnect, qr } = u;
    if (qr) {
      lastState = 'needs_pairing';
      try { qrPng = await QRCode.toDataURL(qr, { width: 420, margin: 4 }); } catch { }
      setStatus('needs_pairing', 'scan the QR at the reader /qr page');
    }
    if (connection === 'open') {
      lastState = 'connected'; connectedAt = Date.now(); backoff = 2000; qrPng = null;
      log('CONNECTED');
      try { if (!CHANNEL_JID) { const meta = await sock.newsletterMetadata('invite', INVITE); CHANNEL_JID = meta.id; log('channel', CHANNEL_JID); } } catch (e) { log('meta err', String(e)); }
      try { await sock.newsletterFollow(CHANNEL_JID); } catch (e) { /* already following */ }
      await subscribe();
      setStatus('connected', 'ok');
    }
    if (connection === 'close') {
      const code = lastDisconnect?.error?.output?.statusCode;
      log('CLOSED', code, lastDisconnect?.error?.message || '');
      try { sock.ev.removeAllListeners(); } catch { }
      if (code === DisconnectReason.loggedOut || code === 401) {
        lastState = 'needs_pairing';
        await setStatus('needs_pairing', 'logged out by WhatsApp; scan a fresh QR');
        try { await auth.clearAll(); } catch (e) { log('clear err', String(e)); }
        auth = null; backoff = 3000;
      } else if (lastState === 'connected') { lastState = 'reconnecting'; setStatus('reconnecting', `code ${code}`); }
      const wait = code === DisconnectReason.restartRequired ? 500 : backoff;
      backoff = Math.min(backoff * 2, 5 * 60 * 1000);
      setTimeout(start, wait);
    }
  });
}

http.createServer((req, res) => {
  if (req.url === QR_PATH) {
    res.setHeader('content-type', 'text/html; charset=utf-8'); res.setHeader('refresh', '10');
    res.end(`<html dir=rtl><body style="font-family:sans-serif;text-align:center">${qrPng ? `<h3>امسح الكود بواتساب: الأجهزة المرتبطة ← ربط جهاز</h3><img src="${qrPng}">` : `<h3>الحالة: ${lastState}</h3>`}</body></html>`);
    return;
  }
  res.setHeader('content-type', 'application/json');
  res.end(JSON.stringify({ ok: true, state: lastState, up: Math.round(process.uptime()), connectedAt, lastPostAt, postsSeen }));
}).listen(PORT, () => log('http on', PORT));

if (SELF_URL) setInterval(() => fetch(SELF_URL + '/health', { signal: AbortSignal.timeout(20000) }).catch(() => { }), 9 * 60 * 1000);
process.on('unhandledRejection', (e) => log('unhandled', String(e)));
process.on('uncaughtException', (e) => log('uncaught', String(e)));
start();
