'use strict';
/**
 * Party relay: комнаты по 4-значному коду, без БД и без авторизации.
 * Всё состояние - в памяти процесса; пустая комната удаляется сразу.
 *
 * Клиент -> сервер (JSON):
 *   {t:"create", nick}                              создать комнату, сервер сам выберет свободный код
 *   {t:"join", code, nick, resume?}                 войти (resume=true: переподключение после обрыва / рестарта сервера)
 *   {t:"mark", kind:"mark"|"sos", x,y,z, dim, ttl}  метка, ttl - оставшаяся жизнь в мс
 *   {t:"clear", kind}                               убрать свою метку
 *   {t:"ping"}
 * Сервер -> клиент:
 *   {t:"joined", code, members:[nick]}
 *   {t:"members", members:[nick], joined:[nick], left:[nick]}
 *   {t:"mark", from, kind, x,y,z, dim, ttl} / {t:"clear", from, kind}
 *   {t:"error", code, msg, fatal}
 * Поле `from` ставит сервер по нику соединения - подделать чужого отправителя нельзя.
 */
const http = require('http');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = parseInt(process.env.PORT || '8080', 10);
const TRUST_PROXY = process.env.TRUST_PROXY === '1';   // за nginx/Render/Cloudflare: брать IP из X-Forwarded-For
const MAX_ROOM_SIZE = 16;
const MAX_ROOMS = 5000;
const MAX_PAYLOAD = 2048;
const NICK_RE = /^[A-Za-z0-9_]{1,16}$/;
const CODE_RE = /^\d{4}$/;
const KINDS = new Set(['mark', 'sos']);
const JOIN_ATTEMPTS_PER_MIN = 10;     // защита от перебора кодов: попыток create/join в минуту с одного IP
const MSG_BURST = 30, MSG_PER_SEC = 15;
const HEARTBEAT_MS = 20000;

/** @type {Map<string, {code:string, members:Map<string, import('ws').WebSocket>}>} */
const rooms = new Map();
/** @type {Map<string, {n:number, reset:number}>} */
const attempts = new Map();

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'content-type': 'text/plain' });
  res.end('party relay ok\n');
});
const wss = new WebSocketServer({ server, maxPayload: MAX_PAYLOAD });

function clientIp(req) {
  if (TRUST_PROXY) {
    const xf = req.headers['x-forwarded-for'];
    if (xf) return String(xf).split(',')[0].trim();
  }
  return req.socket.remoteAddress || 'unknown';
}

function allowAttempt(ip) {
  const now = Date.now();
  let a = attempts.get(ip);
  if (!a || a.reset <= now) { a = { n: 0, reset: now + 60000 }; attempts.set(ip, a); }
  a.n++;
  return a.n <= JOIN_ATTEMPTS_PER_MIN;
}
setInterval(() => { const now = Date.now(); for (const [k, v] of attempts) if (v.reset <= now) attempts.delete(k); }, 60000).unref();

function send(ws, obj) {
  if (ws.readyState === ws.OPEN) ws.send(JSON.stringify(obj));
}
function fail(ws, code, msg, fatal) {
  send(ws, { t: 'error', code, msg, fatal: !!fatal });
  if (fatal) setTimeout(() => ws.close(1008, code), 50);
}
function names(room) { return [...room.members.values()].map(w => w.nick); }
function broadcast(room, obj, except) {
  const text = JSON.stringify(obj);
  for (const w of room.members.values()) if (w !== except && w.readyState === w.OPEN) w.send(text);
}

function freeCode() {
  if (rooms.size >= MAX_ROOMS) return null;
  for (let i = 0; i < 200; i++) {
    const c = String(crypto.randomInt(0, 10000)).padStart(4, '0');
    if (!rooms.has(c)) return c;
  }
  for (let n = 0; n < 10000; n++) { const c = String(n).padStart(4, '0'); if (!rooms.has(c)) return c; }
  return null;
}

function leaveRoom(ws) {
  const room = ws.room;
  if (!room) return;
  ws.room = null;
  const key = ws.nick.toLowerCase();
  if (room.members.get(key) === ws) room.members.delete(key);
  if (room.members.size === 0) { if (rooms.get(room.code) === room) rooms.delete(room.code); return; }
  broadcast(room, { t: 'members', members: names(room), joined: [], left: [ws.nick] });
}

function enter(ws, room, nick) {
  ws.nick = nick;
  ws.room = room;
  room.members.set(nick.toLowerCase(), ws);
  send(ws, { t: 'joined', code: room.code, members: names(room) });
  broadcast(room, { t: 'members', members: names(room), joined: [nick], left: [] }, ws);
}

function num(v, lim) { return typeof v === 'number' && Number.isFinite(v) && Math.abs(v) <= lim; }

function onMessage(ws, msg, ip) {
  switch (msg.t) {
    case 'create':
    case 'join': {
      if (!allowAttempt(ip)) return fail(ws, 'rate', 'Слишком много попыток, подожди минуту', true);
      const nick = msg.nick;
      if (typeof nick !== 'string' || !NICK_RE.test(nick)) return fail(ws, 'nick', 'Некорректный ник', true);
      if (ws.room) leaveRoom(ws);

      if (msg.t === 'create') {
        const code = freeCode();
        if (!code) return fail(ws, 'full', 'Сервер переполнен', true);
        const room = { code, members: new Map() };
        rooms.set(code, room);
        return enter(ws, room, nick);
      }

      const code = msg.code;
      if (typeof code !== 'string' || !CODE_RE.test(code)) return fail(ws, 'code', 'Код - 4 цифры', true);
      let room = rooms.get(code);
      if (!room) {
        // resume: после обрыва/рестарта сервера участники сами пересоздают свою комнату под тем же кодом
        if (msg.resume !== true) return fail(ws, 'no_room', 'Группа с таким кодом не найдена', true);
        if (rooms.size >= MAX_ROOMS) return fail(ws, 'full', 'Сервер переполнен', true);
        room = { code, members: new Map() };
        rooms.set(code, room);
      }
      const key = nick.toLowerCase();
      const old = room.members.get(key);
      if (old) {
        if (msg.resume !== true) return fail(ws, 'nick_taken', 'Ник «' + nick + '» уже есть в этой группе', true);
        old.room = null; room.members.delete(key); old.terminate();   // зависшее старое соединение того же игрока
      }
      if (room.members.size >= MAX_ROOM_SIZE) return fail(ws, 'room_full', 'Группа заполнена', true);
      return enter(ws, room, nick);
    }
    case 'mark': {
      if (!ws.room) return;
      if (!KINDS.has(msg.kind) || !num(msg.x, 3e7) || !num(msg.y, 1e4) || !num(msg.z, 3e7) || !num(msg.ttl, 1e9)) return;
      if (typeof msg.dim !== 'string' || msg.dim.length > 64) return;
      const ttl = Math.max(1000, Math.min(300000, Math.round(msg.ttl)));
      return broadcast(ws.room, { t: 'mark', from: ws.nick, kind: msg.kind, x: msg.x, y: msg.y, z: msg.z, dim: msg.dim, ttl }, ws);
    }
    case 'clear': {
      if (!ws.room || !KINDS.has(msg.kind)) return;
      return broadcast(ws.room, { t: 'clear', from: ws.nick, kind: msg.kind }, ws);
    }
    case 'ping':
      return send(ws, { t: 'pong' });
    default:
  }
}

wss.on('connection', (ws, req) => {
  const ip = clientIp(req);
  ws.alive = true;
  ws.room = null;
  ws.nick = '';
  let tokens = MSG_BURST, last = Date.now();
  ws.on('pong', () => { ws.alive = true; });
  ws.on('message', (data, isBinary) => {
    ws.alive = true;
    const now = Date.now();
    tokens = Math.min(MSG_BURST, tokens + (now - last) / 1000 * MSG_PER_SEC);
    last = now;
    if (--tokens < 0) return;                       // спам молча отбрасываем
    if (isBinary) return;
    let msg;
    try { msg = JSON.parse(data.toString()); } catch { return; }
    if (!msg || typeof msg !== 'object' || typeof msg.t !== 'string') return;
    try { onMessage(ws, msg, ip); } catch (e) { console.error('handler error', e); }
  });
  ws.on('close', () => leaveRoom(ws));
  ws.on('error', () => {});
});

setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false;
    ws.ping();
  }
}, HEARTBEAT_MS).unref();

if (require.main === module) {
  server.listen(PORT, () => console.log('party relay listening on :' + PORT));
}
module.exports = { server, wss, rooms };
