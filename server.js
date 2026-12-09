/**
 * فجر الإمبراطوريات — خادم اللعب الجماعي أونلاين (بدون مكتبات خارجية)
 * Zero-dependency Node.js HTTP + WebSocket (RFC 6455) Lobby & Turn-Sync Server
 *
 * التشغيل:
 *   node server.js
 * ثم افتح المتصفح على:
 *   http://localhost:3000
 */

const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = parseInt(process.env.PORT || '3000', 10);
const HOST = process.env.HOST || '0.0.0.0';
const HTML_FILE = path.join(__dirname, 'index.html');
const TURN_MS = 100; // 10 turns/sec (each turn = 2 simulation steps of 50ms)

let nextClientId = 1;
const clients = new Map(); // id -> client
const rooms = new Map();   // code -> room

// ── RFC 6455 WebSocket Helpers ──────────────────────────────────────────────
function encodeWsFrame(text) {
  const payload = Buffer.from(text, 'utf8');
  const len = payload.length;
  let header;
  if (len < 126) {
    header = Buffer.allocUnsafe(2);
    header[0] = 0x81; // FIN + Text
    header[1] = len;
  } else if (len < 65536) {
    header = Buffer.allocUnsafe(4);
    header[0] = 0x81;
    header[1] = 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.allocUnsafe(10);
    header[0] = 0x81;
    header[1] = 127;
    header.writeUInt32BE(0, 2);
    header.writeUInt32BE(len, 6);
  }
  return Buffer.concat([header, payload]);
}

function encodeWsControl(opcode, payload = Buffer.alloc(0)) {
  const header = Buffer.allocUnsafe(2);
  header[0] = 0x80 | opcode;
  header[1] = payload.length & 0x7f;
  return Buffer.concat([header, payload]);
}

function parseWsFrames(state, chunk, onMessage, onClose) {
  state.buf = Buffer.concat([state.buf, chunk]);
  while (state.buf.length >= 2) {
    const b0 = state.buf[0];
    const b1 = state.buf[1];
    const opcode = b0 & 0x0f;
    const masked = (b1 & 0x80) !== 0;
    let payloadLen = b1 & 0x7f;
    let offset = 2;

    if (payloadLen === 126) {
      if (state.buf.length < 4) return;
      payloadLen = state.buf.readUInt16BE(2);
      offset = 4;
    } else if (payloadLen === 127) {
      if (state.buf.length < 10) return;
      const hi = state.buf.readUInt32BE(2);
      const lo = state.buf.readUInt32BE(6);
      payloadLen = hi * 4294967296 + lo;
      offset = 10;
    }

    const maskLen = masked ? 4 : 0;
    if (state.buf.length < offset + maskLen + payloadLen) return;

    const mask = masked ? state.buf.subarray(offset, offset + 4) : null;
    offset += maskLen;
    const raw = Buffer.from(state.buf.subarray(offset, offset + payloadLen));
    state.buf = state.buf.subarray(offset + payloadLen);

    if (masked && mask) {
      for (let i = 0; i < raw.length; i++) raw[i] ^= mask[i & 3];
    }

    if (opcode === 0x8) { // Close
      onClose();
      return;
    }
    if (opcode === 0x9) { // Ping
      try { state.socket.write(encodeWsControl(0xA, raw)); } catch (_) {}
      continue;
    }
    if (opcode === 0xA) continue; // Pong
    if (opcode === 0x1 || opcode === 0x0) {
      onMessage(raw.toString('utf8'));
    }
  }
}

function send(client, obj) {
  if (!client || client.closed) return;
  try {
    client.socket.write(encodeWsFrame(JSON.stringify(obj)));
  } catch (_) {
    cleanupClient(client);
  }
}

function broadcastRoom(room, obj, exceptId = null) {
  if (!room) return;
  const frame = encodeWsFrame(JSON.stringify(obj));
  for (const slot of room.slots) {
    if (slot.client && !slot.client.closed && slot.client.id !== exceptId) {
      try { slot.client.socket.write(frame); } catch (_) {}
    }
  }
}

function genRoomCode() {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let code = '';
  for (let i = 0; i < 5; i++) code += chars[(Math.random() * chars.length) | 0];
  return rooms.has(code) ? genRoomCode() : code;
}

function serializeRoom(room) {
  return {
    code: room.code,
    hostId: room.hostId,
    started: room.started,
    cfg: room.cfg,
    slots: room.slots.map((s, idx) => ({
      idx,
      type: s.type, // 'human' | 'ai' | 'open' | 'closed'
      clientId: s.client ? s.client.id : null,
      name: s.client ? s.client.name : (s.type === 'ai' ? `ذكاء صناعي ${idx + 1}` : ''),
      civ: s.civ,
      team: s.team,
      ready: s.ready,
    })),
  };
}

function broadcastRoomsList() {
  const list = getOpenRoomsList();
  for (const c of clients.values()) {
    if (!c.roomCode) send(c, { type: 'rooms_list', rooms: list });
  }
}

function getOpenRoomsList() {
  const out = [];
  for (const r of rooms.values()) {
    if (r.started) continue;
    const humans = r.slots.filter(s => s.type === 'human').length;
    const open = r.slots.filter(s => s.type === 'open').length;
    const hostSlot = r.slots.find(s => s.client && s.client.id === r.hostId);
    out.push({
      code: r.code,
      hostName: hostSlot ? hostSlot.client.name : 'مضيف',
      map: r.cfg.map,
      size: r.cfg.size,
      mode: r.cfg.mode,
      humans,
      maxHumans: humans + open,
    });
  }
  return out;
}

function leaveRoom(client) {
  if (!client.roomCode) return;
  const room = rooms.get(client.roomCode);
  client.roomCode = null;
  if (!room) return;

  const slotIdx = room.slots.findIndex(s => s.client && s.client.id === client.id);
  if (slotIdx >= 0) {
    const slot = room.slots[slotIdx];
    const teamIdx = slot.matchTeam;
    slot.client = null;
    slot.ready = false;
    slot.type = room.started ? 'ai' : 'open';

    if (room.started && teamIdx !== undefined) {
      broadcastRoom(room, {
        type: 'player_left',
        team: teamIdx,
        name: client.name,
      });
    }
  }

  const remainingHumans = room.slots.filter(s => s.client && !s.client.closed);
  if (remainingHumans.length === 0) {
    if (room.timer) clearInterval(room.timer);
    rooms.delete(room.code);
  } else {
    if (room.hostId === client.id) {
      room.hostId = remainingHumans[0].client.id;
    }
    if (!room.started) {
      broadcastRoom(room, { type: 'room_state', room: serializeRoom(room) });
    }
  }
  broadcastRoomsList();
}

function cleanupClient(client) {
  if (client.closed) return;
  client.closed = true;
  leaveRoom(client);
  clients.delete(client.id);
  try { client.socket.destroy(); } catch (_) {}
}

function handleMessage(client, raw) {
  let msg;
  try { msg = JSON.parse(raw); } catch (_) { return; }
  if (!msg || typeof msg.type !== 'string') return;

  if (msg.type === 'ping') {
    send(client, { type: 'pong', t: msg.t });
    return;
  }

  if (msg.type === 'set_name') {
    const nm = String(msg.name || '').trim().slice(0, 20);
    if (nm) client.name = nm;
    return;
  }

  if (msg.type === 'list_rooms') {
    send(client, { type: 'rooms_list', rooms: getOpenRoomsList() });
    return;
  }

  if (msg.type === 'create_room') {
    leaveRoom(client);
    if (msg.name) client.name = String(msg.name).trim().slice(0, 20) || client.name;
    const code = genRoomCode();
    const room = {
      code,
      hostId: client.id,
      started: false,
      turn: 0,
      cmdQueue: [],
      timer: null,
      cfg: {
        map: 0, size: 1, mode: 0, res: 1, spd: 1, diff: 1,
      },
      slots: [
        { type: 'human', client, civ: 0, team: 1, ready: true },
        { type: 'open', client: null, civ: 1, team: 2, ready: false },
        { type: 'closed', client: null, civ: 2, team: 3, ready: false },
        { type: 'closed', client: null, civ: 3, team: 4, ready: false },
      ],
    };
    rooms.set(code, room);
    client.roomCode = code;
    send(client, { type: 'room_joined', room: serializeRoom(room), clientId: client.id });
    broadcastRoomsList();
    return;
  }

  if (msg.type === 'join_room') {
    const code = String(msg.code || '').trim().toUpperCase();
    const room = rooms.get(code);
    if (!room) return send(client, { type: 'error', message: 'الغرفة غير موجودة' });
    if (room.started) return send(client, { type: 'error', message: 'المباراة قد بدأت بالفعل' });
    const openSlot = room.slots.find(s => s.type === 'open');
    if (!openSlot) return send(client, { type: 'error', message: 'الغرفة ممتلئة' });

    leaveRoom(client);
    if (msg.name) client.name = String(msg.name).trim().slice(0, 20) || client.name;
    openSlot.type = 'human';
    openSlot.client = client;
    openSlot.ready = false;
    client.roomCode = code;

    send(client, { type: 'room_joined', room: serializeRoom(room), clientId: client.id });
    broadcastRoom(room, { type: 'room_state', room: serializeRoom(room) });
    broadcastRoomsList();
    return;
  }

  if (msg.type === 'leave_room') {
    leaveRoom(client);
    send(client, { type: 'room_left', rooms: getOpenRoomsList() });
    return;
  }

  const room = client.roomCode ? rooms.get(client.roomCode) : null;
  if (!room) return;

  if (msg.type === 'update_room') {
    if (room.hostId !== client.id || room.started) return;
    if (msg.cfg && typeof msg.cfg === 'object') {
      for (const k of ['map', 'size', 'mode', 'res', 'spd', 'diff']) {
        if (typeof msg.cfg[k] === 'number') room.cfg[k] = msg.cfg[k];
      }
    }
    if (typeof msg.slotIdx === 'number' && room.slots[msg.slotIdx]) {
      const s = room.slots[msg.slotIdx];
      if (!s.client && ['open', 'ai', 'closed'].includes(msg.slotType)) {
        s.type = msg.slotType;
        s.ready = (msg.slotType === 'ai');
      }
      if (typeof msg.civ === 'number') s.civ = msg.civ;
      if (typeof msg.team === 'number') s.team = msg.team;
    }
    broadcastRoom(room, { type: 'room_state', room: serializeRoom(room) });
    broadcastRoomsList();
    return;
  }

  if (msg.type === 'update_slot') {
    if (room.started) return;
    const slot = room.slots.find(s => s.client && s.client.id === client.id);
    if (!slot) return;
    if (typeof msg.civ === 'number') slot.civ = msg.civ;
    if (typeof msg.team === 'number') slot.team = msg.team;
    if (typeof msg.ready === 'boolean') slot.ready = msg.ready;
    broadcastRoom(room, { type: 'room_state', room: serializeRoom(room) });
    return;
  }

  if (msg.type === 'chat') {
    const text = String(msg.text || '').trim().slice(0, 200);
    if (!text) return;
    const slot = room.slots.find(s => s.client && s.client.id === client.id);
    broadcastRoom(room, {
      type: 'chat',
      sender: client.name,
      team: slot && slot.matchTeam !== undefined ? slot.matchTeam : -1,
      text,
    });
    return;
  }

  if (msg.type === 'start_match') {
    if (room.hostId !== client.id || room.started) return;
    const activeSlots = room.slots.filter(s => s.type === 'human' || s.type === 'ai');
    if (activeSlots.length < 2) {
      return send(client, { type: 'error', message: 'يجب وجود لاعبين أو ذكاء صناعي واحد على الأقل لبدء المباراة' });
    }
    const unready = activeSlots.find(s => s.type === 'human' && s.client.id !== room.hostId && !s.ready);
    if (unready) {
      return send(client, { type: 'error', message: `اللاعب ${unready.client.name} لم يضغط جاهز بعد` });
    }

    room.started = true;
    room.turn = 0;
    room.cmdQueue = [];
    const seed = (Math.random() * 1e9) | 0;
    const civs = [];
    const teams = [];
    const humans = [];
    const names = [];

    activeSlots.forEach((s, idx) => {
      s.matchTeam = idx;
      civs.push(s.civ);
      teams.push(s.team);
      names.push(s.client ? s.client.name : `ذكاء صناعي ${idx + 1}`);
      if (s.type === 'human' && s.client) humans.push(idx);
    });

    const matchCfg = {
      ...room.cfg,
      pl: Math.max(0, activeSlots.length - 2),
      tm: 0,
    };

    for (const s of activeSlots) {
      if (s.type === 'human' && s.client) {
        send(s.client, {
          type: 'match_start',
          seed,
          cfg: matchCfg,
          civs,
          teams,
          humans,
          names,
          me: s.matchTeam,
        });
      }
    }

    room.timer = setInterval(() => {
      if (!rooms.has(room.code)) return;
      const cmds = room.cmdQueue.splice(0, room.cmdQueue.length);
      room.turn++;
      broadcastRoom(room, { type: 'turn', turn: room.turn, cmds });
    }, TURN_MS);

    broadcastRoomsList();
    return;
  }

  if (msg.type === 'cmd') {
    if (!room.started || !msg.act) return;
    const slot = room.slots.find(s => s.client && s.client.id === client.id);
    if (!slot || slot.matchTeam === undefined) return;
    room.cmdQueue.push({ team: slot.matchTeam, act: msg.act });
    return;
  }

  if (msg.type === 'resign') {
    if (!room.started) return;
    const slot = room.slots.find(s => s.client && s.client.id === client.id);
    if (!slot || slot.matchTeam === undefined) return;
    room.cmdQueue.push({ team: slot.matchTeam, act: { k: 'resign' } });
    return;
  }
}

// ── HTTP + WebSocket Upgrade Server ─────────────────────────────────────────
const server = http.createServer((req, res) => {
  const urlPath = (req.url || '/').split('?')[0];
  if (urlPath === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ status: 'ok', clients: clients.size, rooms: rooms.size }));
    return;
  }
  if (urlPath === '/icon.png' || urlPath === '/favicon.ico') {
    fs.readFile(path.join(__dirname, 'icon.png'), (err, data) => {
      if (err) { res.writeHead(404); res.end(); return; }
      res.writeHead(200, { 'Content-Type': 'image/png', 'Cache-Control': 'public, max-age=86400' });
      res.end(data);
    });
    return;
  }
  if (urlPath === '/' || urlPath === '/index.html' || decodeURIComponent(urlPath) === '/فجر الإمبراطوريات.html') {
    fs.readFile(HTML_FILE, (err, data) => {
      if (err) {
        res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' });
        res.end('تعذر العثور على ملف اللعبة: ' + HTML_FILE);
        return;
      }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
      res.end(data);
    });
    return;
  }
  res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Not Found');
});

server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  if (!key) { socket.destroy(); return; }
  const accept = crypto
    .createHash('sha1')
    .update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11')
    .digest('base64');

  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
    'Upgrade: websocket\r\n' +
    'Connection: Upgrade\r\n' +
    `Sec-WebSocket-Accept: ${accept}\r\n\r\n`
  );

  const client = {
    id: nextClientId++,
    name: `لاعب ${nextClientId}`,
    socket,
    buf: Buffer.alloc(0),
    roomCode: null,
    closed: false,
  };
  clients.set(client.id, client);
  send(client, { type: 'welcome', clientId: client.id, rooms: getOpenRoomsList() });

  socket.on('data', chunk => {
    parseWsFrames(
      client,
      chunk,
      text => handleMessage(client, text),
      () => cleanupClient(client)
    );
  });
  socket.on('close', () => cleanupClient(client));
  socket.on('error', () => cleanupClient(client));
});

server.listen(PORT, HOST, () => {
  console.log(`فجر الإمبراطوريات — خادم اللعب أونلاين يعمل على:`);
  console.log(`  http://localhost:${PORT}`);
  console.log(`  WebSocket: ws://localhost:${PORT}`);
});