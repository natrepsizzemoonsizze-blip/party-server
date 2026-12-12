'use strict';
const assert = require('assert');
const WebSocket = require('ws');
const { server, rooms } = require('./server');

function client(port) {
  return new Promise(res => {
    const ws = new WebSocket('ws://127.0.0.1:' + port);
    ws.inbox = [];
    ws.on('message', d => { const m = JSON.parse(d); ws.inbox.push(m); ws.emit('m', m); });
    ws.on('open', () => res(ws));
  });
}
const next = (ws, pred) => new Promise((res, rej) => {
  const f = ws.inbox.find(pred); if (f) { ws.inbox.splice(ws.inbox.indexOf(f), 1); return res(f); }
  const t = setTimeout(() => rej(new Error('timeout')), 1500);
  ws.on('m', function h(m) { if (pred(m)) { clearTimeout(t); ws.off('m', h); ws.inbox.splice(ws.inbox.indexOf(m), 1); res(m); } });
});
const s = (ws, o) => ws.send(JSON.stringify(o));

server.listen(0, async () => {
  const port = server.address().port;
  try {
    const a = await client(port), b = await client(port), c = await client(port);
    s(a, { t: 'create', nick: 'Alice' });
    const ja = await next(a, m => m.t === 'joined');
    assert(/^\d{4}$/.test(ja.code)); assert.deepStrictEqual(ja.members, ['Alice']);

    s(b, { t: 'join', code: ja.code, nick: 'Bob' });
    const jb = await next(b, m => m.t === 'joined');
    assert.deepStrictEqual(jb.members.sort(), ['Alice', 'Bob']);
    const ma = await next(a, m => m.t === 'members');
    assert.deepStrictEqual(ma.joined, ['Bob']);

    // метка: доходит другому, отправителю - нет, from ставит сервер
    s(a, { t: 'mark', kind: 'sos', x: 1.5, y: 64, z: -3, dim: 'minecraft:overworld/an0', ttl: 99999999, from: 'Evil' });
    const mk = await next(b, m => m.t === 'mark');
    assert.strictEqual(mk.from, 'Alice'); assert.strictEqual(mk.ttl, 300000); assert.strictEqual(mk.kind, 'sos');
    await new Promise(r => setTimeout(r, 100));
    assert(!a.inbox.some(m => m.t === 'mark'));
    // мусор игнорируется
    s(a, { t: 'mark', kind: 'bad', x: 1, y: 1, z: 1, dim: 'x', ttl: 1 });
    s(a, { t: 'mark', kind: 'mark', x: 'NaN', y: 1, z: 1, dim: 'x', ttl: 1 });
    s(a, { t: 'clear', kind: 'sos' });
    const cl = await next(b, m => m.t === 'clear'); assert.strictEqual(cl.from, 'Alice');
    await new Promise(r => setTimeout(r, 100));
    assert(!b.inbox.some(m => m.t === 'mark'));

    // ошибки входа
    s(c, { t: 'join', code: '0000'.replace('0000', ja.code === '0000' ? '0001' : '0000'), nick: 'Carl' });
    const e1 = await next(c, m => m.t === 'error'); assert.strictEqual(e1.code, 'no_room'); assert(e1.fatal);
    const d = await client(port);
    s(d, { t: 'join', code: ja.code, nick: 'bob' });
    const e2 = await next(d, m => m.t === 'error'); assert.strictEqual(e2.code, 'nick_taken');

    // выход -> members, пустая комната удаляется
    b.close();
    const ml = await next(a, m => m.t === 'members' && m.left.length); assert.deepStrictEqual(ml.left, ['Bob']);
    a.close();
    await new Promise(r => setTimeout(r, 150));
    assert.strictEqual(rooms.size, 0);

    // resume пересоздаёт комнату под тем же кодом
    const r1 = await client(port);
    s(r1, { t: 'join', code: '4242', nick: 'Zed', resume: true });
    const jr = await next(r1, m => m.t === 'joined'); assert.strictEqual(jr.code, '4242');
    console.log('server tests OK');
    process.exit(0);
  } catch (e) { console.error('FAIL', e); process.exit(1); }
});
