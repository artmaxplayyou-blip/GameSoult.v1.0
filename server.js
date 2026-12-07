// Soul Dead — сервер кооператива (без внешних зависимостей, нужен только Node.js 16+)
// Запуск:  node server.js   (или двойной клик по start.bat)
const http = require('http');
const fs = require('fs');
const path = require('path');
const os = require('os');
const crypto = require('crypto');

const PORT = parseInt(process.env.PORT || process.argv[2] || '3000', 10);
const MAX_PLAYERS = 6;
const GAME_FILE = path.join(__dirname, 'game.html');

function lanIPs() {
  const out = [];
  const ifs = os.networkInterfaces();
  for (const name in ifs) for (const i of ifs[name] || []) {
    if (i.family === 'IPv4' && !i.internal) out.push(i.address);
  }
  return out;
}

const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (url === '/' || url === '/index.html' || url === '/game.html') {
    fs.readFile(GAME_FILE, (err, data) => {
      if (err) { res.writeHead(500); res.end('game.html не найден рядом с server.js'); return; }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
      res.end(data);
    });
  } else if (url === '/api/ips') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ port: PORT, ips: lanIPs() }));
  } else {
    res.writeHead(404); res.end('not found');
  }
});

/* ---------- минимальный WebSocket ---------- */
const clients = new Map(); // id -> {sock, buf}
let hostId = null;

function sendFrame(sock, str) {
  if (sock.destroyed) return;
  const payload = Buffer.from(str, 'utf8');
  const n = payload.length;
  let head;
  if (n < 126) head = Buffer.from([0x81, n]);
  else if (n < 65536) { head = Buffer.alloc(4); head[0] = 0x81; head[1] = 126; head.writeUInt16BE(n, 2); }
  else { head = Buffer.alloc(10); head[0] = 0x81; head[1] = 127; head.writeBigUInt64BE(BigInt(n), 2); }
  try { sock.write(Buffer.concat([head, payload])); } catch (e) {}
}
function sendTo(id, obj) { const c = clients.get(id); if (c) sendFrame(c.sock, typeof obj === 'string' ? obj : JSON.stringify(obj)); }

function freeId() { for (let i = 0; i < MAX_PLAYERS; i++) if (!clients.has(i)) return i; return -1; }

function drop(id) {
  if (!clients.has(id)) return;
  const c = clients.get(id);
  clients.delete(id);
  try { c.sock.destroy(); } catch (e) {}
  if (id === hostId) {
    hostId = null;
    for (const k of clients.keys()) sendTo(k, { t: 'closed' });
    console.log('[-] хост вышел, комната закрыта');
  } else if (hostId !== null) {
    sendTo(hostId, { t: 'peer-', id });
    console.log('[-] игрок', id, 'вышел');
  }
}

function onMessage(id, text) {
  let m;
  try { m = JSON.parse(text); } catch (e) { return; }
  if (m.t === 'host') {
    if (hostId !== null && hostId !== id) { sendTo(id, { t: 'err', msg: 'Хост уже есть' }); return; }
    hostId = id;
    sendTo(id, { t: 'hosted', id });
    // все, кто уже висит в ожидании, становятся пирами
    for (const k of clients.keys()) if (k !== id && clients.get(k).joined) sendTo(id, { t: 'peer+', id: k, name: clients.get(k).name });
    console.log('[+] хост создал игру (id ' + id + ')');
    return;
  }
  if (m.t === 'join') {
    if (hostId === null) { sendTo(id, { t: 'err', msg: 'Игра ещё не создана хостом' }); return; }
    const c = clients.get(id); c.joined = true; c.name = String(m.name || 'Игрок').slice(0, 14);
    sendTo(id, { t: 'joined', id });
    sendTo(hostId, { t: 'peer+', id, name: c.name });
    console.log('[+] игрок', id, c.name);
    return;
  }
  if (id === hostId) {
    // хост -> клиентам: {to:'all'|id, ...}
    const to = m.to; delete m.to;
    const s = JSON.stringify(m);
    if (to === 'all' || to === undefined) { for (const k of clients.keys()) if (k !== hostId) sendTo(k, s); }
    else sendTo(to, s);
  } else if (hostId !== null) {
    m.from = id;
    sendTo(hostId, m);
  }
}

server.on('upgrade', (req, sock) => {
  if ((req.url || '').split('?')[0] !== '/ws') { sock.destroy(); return; }
  const key = req.headers['sec-websocket-key'];
  if (!key) { sock.destroy(); return; }
  const id = freeId();
  const accept = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  sock.setNoDelay(true);
  if (id < 0) { sendFrame(sock, JSON.stringify({ t: 'err', msg: 'Комната заполнена (максимум ' + MAX_PLAYERS + ')' })); setTimeout(() => sock.destroy(), 200); return; }
  const c = { sock, buf: Buffer.alloc(0), joined: false, name: '' };
  clients.set(id, c);
  sendFrame(sock, JSON.stringify({ t: 'hello', id, hostExists: hostId !== null }));

  sock.on('data', chunk => {
    c.buf = Buffer.concat([c.buf, chunk]);
    for (;;) {
      const b = c.buf;
      if (b.length < 2) return;
      const op = b[0] & 0x0f; let len = b[1] & 0x7f, off = 2;
      if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (b.length < 10) return; len = Number(b.readBigUInt64BE(2)); off = 10; }
      const masked = (b[1] & 0x80) !== 0;
      if (masked) off += 4;
      if (b.length < off + len) return;
      let payload = b.subarray(off, off + len);
      if (masked) { const mk = b.subarray(off - 4, off); const p = Buffer.alloc(len); for (let i = 0; i < len; i++) p[i] = payload[i] ^ mk[i & 3]; payload = p; }
      c.buf = b.subarray(off + len);
      if (op === 8) { drop(id); return; }
      if (op === 9) { try { sock.write(Buffer.concat([Buffer.from([0x8a, payload.length]), payload])); } catch (e) {} continue; }
      if (op === 1) onMessage(id, payload.toString('utf8'));
    }
  });
  sock.on('close', () => drop(id));
  sock.on('error', () => drop(id));
});

server.listen(PORT, '0.0.0.0', () => {
  console.log('\n  === SOUL DEAD — КООПЕРАТИВ ===\n');
  console.log('  Хост (ты) открой:      http://localhost:' + PORT);
  for (const ip of lanIPs()) console.log('  Остальные игроки:      http://' + ip + ':' + PORT);
  console.log('\n  Все устройства должны быть в одной Wi-Fi/LAN сети.');
  console.log('  Если не подключается — разреши Node.js в брандмауэре Windows.\n');
});
