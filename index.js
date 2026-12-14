// Velabruma · servidor multiplayer (Render)
// WebSocket em tempo real. O Supabase só confirma quem é o jogador (login anônimo).
// Variáveis de ambiente:
//   SUPABASE_URL        https://xxxx.supabase.co   (se vazio, aceita qualquer jogador: modo de teste)
//   SUPABASE_ANON_KEY   chave "anon public" do projeto
//   MAX_PLAYERS         jogadores por sala (padrão 4)
//   PORT                o Render define sozinho
'use strict';
const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = +process.env.PORT || 8080;
const SUPABASE_URL = (process.env.SUPABASE_URL || '').replace(/\/+$/, '');
const SUPABASE_ANON_KEY = process.env.SUPABASE_ANON_KEY || '';
const MAX_PLAYERS = Math.max(2, Math.min(8, +process.env.MAX_PLAYERS || 4));
const REQUIRE_AUTH = !!SUPABASE_URL;
const MAX_MSG = 16 * 1024;          // bytes por mensagem
const MAX_RATE = 90;                // mensagens por segundo por jogador
const HIT_CAP = 3000;               // dano máximo aceito num golpe
const HEARTBEAT_MS = 20000;

// ---------- utilidades ----------
const log = (...a) => console.log(new Date().toISOString().slice(11, 19), ...a);
const clean = (s, n) => String(s ?? '').replace(/[\u0000-\u001f<>]/g, '').trim().slice(0, n);
const num = (v, d = 0) => (Number.isFinite(+v) ? +v : d);
const MAPS = new Set(['forest', 'cave']);

// ---------- login (Supabase) ----------
const tokenCache = new Map(); // token -> { uid, exp }
async function verify(token) {
  if (!REQUIRE_AUTH) return { uid: 'guest-' + Math.random().toString(36).slice(2, 10) };
  if (!token) throw new Error('sem token');
  const hit = tokenCache.get(token);
  if (hit && hit.exp > Date.now()) return { uid: hit.uid };
  const ctl = new AbortController(); const to = setTimeout(() => ctl.abort(), 6000);
  try {
    const r = await fetch(SUPABASE_URL + '/auth/v1/user', { headers: { apikey: SUPABASE_ANON_KEY, Authorization: 'Bearer ' + token }, signal: ctl.signal });
    if (!r.ok) throw new Error('token recusado (' + r.status + ')');
    const u = await r.json();
    if (!u || !u.id) throw new Error('usuário inválido');
    tokenCache.set(token, { uid: u.id, exp: Date.now() + 10 * 60 * 1000 });
    if (tokenCache.size > 2000) tokenCache.delete(tokenCache.keys().next().value);
    return { uid: u.id };
  } finally { clearTimeout(to); }
}

// ---------- salas ----------
const rooms = new Map(); // code -> Room
let nextId = 1;
function getRoom(code) {
  let r = rooms.get(code);
  if (!r) { r = { code, players: new Map(), host: 0, auth: {}, created: Date.now() }; rooms.set(code, r); }
  return r;
}
function send(p, obj) {
  if (!p || p.ws.readyState !== 1) return;
  // estado antigo não vale a pena se a conexão do jogador está engarrafada
  if (p.ws.bufferedAmount > 96 * 1024 && (obj.t === 'p' || obj.t === 'es')) return;
  try { p.ws.send(JSON.stringify(obj)); } catch (e) { /* conexão caiu */ }
}
function sendRaw(p, raw) {
  if (!p || p.ws.readyState !== 1) return;
  if (p.ws.bufferedAmount > 96 * 1024) return;
  try { p.ws.send(raw); } catch (e) { /* ignora */ }
}
function others(room, p, fn) { for (const q of room.players.values()) if (q !== p) fn(q); }
function authorityOf(room, map) {
  let id = room.auth[map];
  let ap = id && room.players.get(id);
  if (ap && ap.map === map) return ap;
  // escolhe o jogador mais antigo (menor id) que está no mapa
  ap = null;
  for (const q of room.players.values()) if (q.map === map && (!ap || q.id < ap.id)) ap = q;
  const nid = ap ? ap.id : 0;
  if (nid !== (room.auth[map] || 0)) { room.auth[map] = nid; for (const q of room.players.values()) send(q, { t: 'auth', map, id: nid }); }
  return ap;
}
function pickHost(room) {
  let h = room.players.get(room.host);
  if (h) return h;
  h = null; for (const q of room.players.values()) if (!h || q.id < h.id) h = q;
  room.host = h ? h.id : 0;
  for (const q of room.players.values()) send(q, { t: 'host', id: room.host });
  return h;
}
function publicInfo(q) { return { id: q.id, name: q.name, look: q.look, map: q.map, s: q.s }; }
function leave(p) {
  const room = p.room; if (!room || !room.players.has(p.id)) return;
  room.players.delete(p.id);
  for (const q of room.players.values()) send(q, { t: 'leave', id: p.id });
  if (!room.players.size) { rooms.delete(room.code); log('sala', room.code, 'fechada'); return; }
  for (const m of MAPS) if (room.auth[m] === p.id) { room.auth[m] = 0; authorityOf(room, m); }
  if (room.host === p.id) { room.host = 0; pickHost(room); }
  log(p.name, 'saiu de', room.code, '(' + room.players.size + ')');
}

function joinRoom(p, msg) {
  let code = clean(msg.room, 12).toUpperCase().replace(/[^A-Z0-9]/g, '');
  if (!code) { // sala pública: primeira com vaga
    for (const r of rooms.values()) if (r.code.startsWith('PUB') && r.players.size < MAX_PLAYERS) { code = r.code; break; }
    if (!code) code = 'PUB' + Math.random().toString(36).slice(2, 6).toUpperCase();
  }
  const room = getRoom(code);
  if (room.players.size >= MAX_PLAYERS) { send(p, { t: 'err', m: 'Sala cheia (' + MAX_PLAYERS + ' jogadores).' }); return false; }
  for (const q of room.players.values()) if (q.uid === p.uid) { send(p, { t: 'err', m: 'Você já está nesta sala em outro aparelho.' }); return false; }
  p.id = nextId++; p.room = room; p.map = MAPS.has(msg.map) ? msg.map : 'forest';
  p.look = msg.look && typeof msg.look === 'object' ? msg.look : null;
  p.s = null;
  room.players.set(p.id, p);
  if (!room.host || !room.players.has(room.host)) room.host = p.id;
  for (const m of MAPS) if (!room.auth[m] || !room.players.has(room.auth[m])) room.auth[m] = 0;
  authorityOf(room, p.map);
  send(p, { t: 'welcome', id: p.id, room: code, host: room.host, max: MAX_PLAYERS, auth: room.auth, players: [...room.players.values()].filter(q => q !== p).map(publicInfo), now: Date.now() });
  others(room, p, q => send(q, { t: 'join', p: publicInfo(p) }));
  log(p.name, 'entrou em', code, '(' + room.players.size + ')');
  return true;
}

// ---------- mensagens ----------
function handle(p, msg, raw) {
  const room = p.room;
  switch (msg.t) {
    case 'ping': return send(p, { t: 'pong', c: msg.c, now: Date.now() });
    case 'p': { // estado do jogador: repassa na hora para quem está no mesmo mapa
      if (!room) return;
      const m = MAPS.has(msg.m) ? msg.m : p.map;
      if (m !== p.map) { p.map = m; for (const k of MAPS) authorityOf(room, k); }
      const x = num(msg.x), y = num(msg.y);
      if (Math.abs(x) > 1e5 || Math.abs(y) > 1e5) return;
      p.s = { x, y, f: num(msg.f), a: clean(msg.a, 14), fr: num(msg.fr) | 0, s: clean(msg.s, 10), hp: num(msg.hp), mh: num(msg.mh) };
      const out = JSON.stringify({ t: 'p', id: p.id, m, x, y, f: p.s.f, a: p.s.a, fr: p.s.fr, s: p.s.s, hp: p.s.hp, mh: p.s.mh });
      others(room, p, q => { if (q.map === m) sendRaw(q, out); });
      return;
    }
    case 'look': {
      if (!room || !msg.look || typeof msg.look !== 'object') return;
      p.look = msg.look; others(room, p, q => send(q, { t: 'look', id: p.id, look: p.look })); return;
    }
    case 'es': { // fotografia dos inimigos, só a autoridade do mapa pode mandar
      if (!room || authorityOf(room, p.map) !== p) return;
      const out = JSON.stringify({ t: 'es', m: p.map, e: msg.e, sh: msg.sh });
      others(room, p, q => { if (q.map === p.map) sendRaw(q, out); });
      return;
    }
    case 'hit': case 'inf': case 'parry': { // golpe de um jogador em inimigo → autoridade
      if (!room) return;
      const a = authorityOf(room, p.map); if (!a || a === p) return;
      if (msg.t === 'hit') { msg.d = Math.max(0, Math.min(HIT_CAP, num(msg.d))); }
      msg.from = p.id; send(a, msg); return;
    }
    case 'hurt': case 'kill': { // autoridade → jogador atingido / jogador que mereceu a recompensa
      if (!room || authorityOf(room, p.map) !== p) return;
      const q = room.players.get(msg.to); if (!q || (msg.t === 'hurt' && q.map !== p.map)) return;
      delete msg.to; send(q, msg); return;
    }
    case 'shot': case 'zone': {
      if (!room) return;
      const out = JSON.stringify(Object.assign({}, msg, { id: p.id }));
      others(room, p, q => { if (q.map === p.map) sendRaw(q, out); });
      return;
    }
    case 'world': { // hora e clima, só o anfitrião
      if (!room || room.host !== p.id) return;
      const out = JSON.stringify({ t: 'world', clock: num(msg.clock), day: num(msg.day) | 0, w: clean(msg.w, 10) });
      others(room, p, q => sendRaw(q, out)); return;
    }
    case 'chat': {
      if (!room) return;
      const text = clean(msg.m, 120); if (!text) return;
      if (Date.now() - (p.lastChat || 0) < 700) return; p.lastChat = Date.now();
      const out = { t: 'chat', id: p.id, name: p.name, m: text };
      for (const q of room.players.values()) send(q, out); return;
    }
    default: return;
  }
}

// ---------- servidor HTTP + WebSocket ----------
// login anônimo feito pelo servidor: o jogo não precisa saber nada do Supabase
const guestHits = new Map(); // ip -> { n, t }
function readJson(req, max = 2048) {
  return new Promise(resolve => {
    let b = ''; req.on('data', d => { b += d; if (b.length > max) { b = ''; req.destroy(); } });
    req.on('end', () => { try { resolve(JSON.parse(b || '{}')); } catch (e) { resolve({}); } });
    req.on('error', () => resolve({}));
  });
}
async function guestLogin(body) {
  if (!REQUIRE_AUTH) return { token: '', refresh: '', exp: Math.floor(Date.now() / 1000) + 3600, uid: '' };
  const refresh = typeof body.refresh === 'string' ? body.refresh.slice(0, 200) : '';
  const call = async (path, payload) => {
    const ctl = new AbortController(); const to = setTimeout(() => ctl.abort(), 8000);
    try { return await fetch(SUPABASE_URL + path, { method: 'POST', headers: { apikey: SUPABASE_ANON_KEY, 'Content-Type': 'application/json' }, body: JSON.stringify(payload), signal: ctl.signal }); }
    finally { clearTimeout(to); }
  };
  let r = null;
  if (refresh) { try { r = await call('/auth/v1/token?grant_type=refresh_token', { refresh_token: refresh }); if (!r.ok) r = null; } catch (e) { r = null; } }
  if (!r) r = await call('/auth/v1/signup', { data: {} });
  if (!r.ok) throw new Error('Supabase recusou (' + r.status + '). Ative "Allow anonymous sign-ins".');
  const j = await r.json();
  return { token: j.access_token, refresh: j.refresh_token, exp: j.expires_at || Math.floor(Date.now() / 1000) + (j.expires_in || 3600), uid: j.user && j.user.id };
}

const server = http.createServer(async (req, res) => {
  const cors = { 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Headers': 'Content-Type', 'Access-Control-Allow-Methods': 'GET,POST,OPTIONS', 'Cache-Control': 'no-store' };
  if (req.method === 'OPTIONS') { res.writeHead(204, cors); return res.end(); }
  if (req.method === 'POST' && req.url === '/guest') {
    const ip = (req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').toString().split(',')[0].trim();
    const now = Date.now(), h = guestHits.get(ip) || { n: 0, t: now };
    if (now - h.t > 60000) { h.n = 0; h.t = now; }
    guestHits.set(ip, h); if (guestHits.size > 5000) guestHits.clear();
    if (++h.n > 20) { res.writeHead(429, Object.assign({ 'Content-Type': 'application/json' }, cors)); return res.end('{"error":"muitas tentativas"}'); }
    try {
      const out = await guestLogin(await readJson(req));
      res.writeHead(200, Object.assign({ 'Content-Type': 'application/json' }, cors)); return res.end(JSON.stringify(out));
    } catch (e) {
      res.writeHead(502, Object.assign({ 'Content-Type': 'application/json' }, cors)); return res.end(JSON.stringify({ error: String(e.message || e) }));
    }
  }
  if (req.url === '/health' || req.url === '/') {
    let n = 0; for (const r of rooms.values()) n += r.players.size;
    res.writeHead(200, Object.assign({ 'Content-Type': 'application/json' }, cors));
    return res.end(JSON.stringify({ ok: true, game: 'velabruma', rooms: rooms.size, players: n, auth: REQUIRE_AUTH }));
  }
  res.writeHead(404, cors); res.end('não encontrado');
});
const wss = new WebSocketServer({ server, maxPayload: MAX_MSG, perMessageDeflate: false });

wss.on('connection', (ws, req) => {
  if (ws._socket && ws._socket.setNoDelay) ws._socket.setNoDelay(true); // sem atraso do algoritmo de Nagle
  const p = { ws, id: 0, uid: '', name: 'Viajante', room: null, map: 'forest', look: null, s: null, alive: true, tokens: MAX_RATE, tAt: Date.now(), authed: false };
  ws.on('pong', () => { p.alive = true; });
  const kill = setTimeout(() => { if (!p.authed) ws.close(4001, 'tempo esgotado'); }, 10000);
  ws.on('message', async (data, isBinary) => {
    if (isBinary) return;
    const now = Date.now(); p.tokens = Math.min(MAX_RATE, p.tokens + (now - p.tAt) / 1000 * MAX_RATE); p.tAt = now;
    if (--p.tokens < 0) return; // excesso de mensagens: ignora
    let msg; try { msg = JSON.parse(data.toString()); } catch (e) { return; }
    if (!msg || typeof msg.t !== 'string') return;
    if (!p.authed) {
      if (msg.t !== 'hello' || p.authing) return;
      p.authing = true;
      try {
        const { uid } = await verify(msg.token);
        p.uid = uid; p.name = clean(msg.name, 16) || 'Viajante'; p.authed = true; clearTimeout(kill);
        if (!joinRoom(p, msg)) { p.authed = false; p.authing = false; setTimeout(() => ws.close(4002, 'sala indisponível'), 200); }
      } catch (e) { send(p, { t: 'err', m: 'Login recusado: ' + (e.message || e) }); setTimeout(() => ws.close(4003, 'login'), 200); }
      return;
    }
    try { handle(p, msg); } catch (e) { log('erro', e.message); }
  });
  ws.on('close', () => { clearTimeout(kill); leave(p); });
  ws.on('error', () => { /* tratado no close */ });
});

// derruba conexões mortas (celular que perdeu o sinal)
setInterval(() => {
  for (const ws of wss.clients) { const p = ws; if (p._dead) { ws.terminate(); continue; } p._dead = true; try { ws.ping(); } catch (e) { /* ok */ } }
}, HEARTBEAT_MS);
wss.on('connection', ws => { ws.on('pong', () => { ws._dead = false; }); ws.on('message', () => { ws._dead = false; }); });

server.listen(PORT, () => log('Velabruma multiplayer ouvindo na porta', PORT, REQUIRE_AUTH ? '(login Supabase ligado)' : '(modo de teste: sem login)'));
process.on('SIGTERM', () => { wss.close(); server.close(() => process.exit(0)); });
