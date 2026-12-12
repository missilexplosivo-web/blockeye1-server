'use strict';

const http = require('node:http');
const crypto = require('node:crypto');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT || 10000);
const MAX_ROOMS = clampInt(process.env.MAX_ROOMS, 4, 1, 4);
const MAX_PLAYERS_PER_ROOM = clampInt(process.env.MAX_PLAYERS_PER_ROOM, 16, 2, 16);
const TICK_RATE = clampInt(process.env.TICK_RATE, 15, 5, 20);
const MAX_MESSAGE_BYTES = 8 * 1024;
const HEARTBEAT_MS = 25000;
const ROOM_CODES = ['ALFA', 'BRAVO', 'CHARLIE', 'DELTA'].slice(0, MAX_ROOMS);

function clampInt(value, fallback, min, max) {
  const n = Number.parseInt(value, 10);
  return Number.isFinite(n) ? Math.max(min, Math.min(max, n)) : fallback;
}
function now() { return Date.now(); }
function safeName(value) {
  return String(value || 'Player').replace(/[^\p{L}\p{N}_ -]/gu, '').trim().slice(0, 18) || 'Player';
}
function finite(n, fallback = 0) {
  return Number.isFinite(Number(n)) ? Number(n) : fallback;
}
function send(ws, data) {
  if (ws.readyState === WebSocket.OPEN) {
    try { ws.send(JSON.stringify(data)); } catch {}
  }
}
function broadcast(room, data, exceptId = null) {
  const payload = JSON.stringify(data);
  for (const player of room.players.values()) {
    if (player.id !== exceptId && player.ws.readyState === WebSocket.OPEN) {
      try { player.ws.send(payload); } catch {}
    }
  }
}
function publicPlayer(p) {
  return {
    id: p.id, name: p.name, team: p.team,
    x: p.x, y: p.y, z: p.z, yaw: p.yaw, pitch: p.pitch,
    hp: p.hp, kills: p.kills, deaths: p.deaths,
    weapon: p.weapon, alive: p.alive
  };
}

const rooms = new Map(ROOM_CODES.map(code => [code, {
  code, players: new Map(), createdAt: now(), matchStartedAt: null
}]));
const clients = new Map();
const server = http.createServer((req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  res.setHeader('Cache-Control', 'no-store');

  if (req.method === 'OPTIONS') {
    res.writeHead(204); return res.end();
  }
  if (req.method === 'GET' && (url.pathname === '/' || url.pathname === '/health')) {
    const roomStats = [...rooms.values()].map(r => ({
      room: r.code, players: r.players.size, capacity: MAX_PLAYERS_PER_ROOM
    }));
    const body = {
      ok: true, service: 'BLOCKEYE ARENA I',
      status: 'awake', uptimeSeconds: Math.floor(process.uptime()),
      playersOnline: clients.size, maxPlayersPerRoom: MAX_PLAYERS_PER_ROOM,
      maxRooms: MAX_ROOMS, rooms: roomStats, timestamp: new Date().toISOString()
    };
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    return res.end(JSON.stringify(body));
  }
  if (req.method === 'GET' && url.pathname === '/favicon.ico') {
    res.writeHead(204); return res.end();
  }
  res.writeHead(404, { 'Content-Type': 'application/json; charset=utf-8' });
  res.end(JSON.stringify({ ok: false, error: 'not_found' }));
});

const wss = new WebSocketServer({
  noServer: true,
  maxPayload: MAX_MESSAGE_BYTES,
  perMessageDeflate: false
});

server.on('upgrade', (req, socket, head) => {
  const pathname = new URL(req.url, `http://${req.headers.host || 'localhost'}`).pathname;
  if (pathname !== '/ws') {
    socket.write('HTTP/1.1 404 Not Found\r\n\r\n'); return socket.destroy();
  }
  wss.handleUpgrade(req, socket, head, ws => wss.emit('connection', ws, req));
});

function leaveRoom(player, reason = 'left') {
  if (!player || !player.room) return;
  const room = rooms.get(player.room);
  if (room) {
    room.players.delete(player.id);
    broadcast(room, { type: 'player_left', id: player.id, reason });
  }
  player.room = null;
  if (room && room.players.size === 0) room.matchStartedAt = null;
}

function joinRoom(player, requestedCode) {
  const code = String(requestedCode || '').toUpperCase();
  const room = rooms.get(code);
  if (!room) return send(player.ws, { type: 'error', code: 'ROOM_NOT_FOUND', message: 'Sala não encontrada.' });
  if (room.players.size >= MAX_PLAYERS_PER_ROOM) {
    return send(player.ws, { type: 'error', code: 'ROOM_FULL', message: 'Sala cheia.' });
  }
  if (player.room) leaveRoom(player, 'switch_room');
  player.room = code;
  player.x = (Math.random() - 0.5) * 4;
  player.y = 0;
  player.z = (Math.random() - 0.5) * 4;
  player.hp = 100;
  player.alive = true;
  player.team = room.players.size % 2 === 0 ? 'blue' : 'red';
  room.players.set(player.id, player);
  if (!room.matchStartedAt) room.matchStartedAt = now();

  send(player.ws, {
    type: 'joined', room: code, selfId: player.id,
    players: [...room.players.values()].map(publicPlayer),
    capacity: MAX_PLAYERS_PER_ROOM
  });
  broadcast(room, { type: 'player_joined', player: publicPlayer(player) }, player.id);
}

function handleMessage(player, raw) {
  let msg;
  try { msg = JSON.parse(raw.toString()); } catch {
    return send(player.ws, { type: 'error', code: 'BAD_JSON', message: 'Mensagem inválida.' });
  }
  if (!msg || typeof msg !== 'object' || Array.isArray(msg)) return;

  switch (msg.type) {
    case 'ping':
      return send(player.ws, { type: 'pong', t: finite(msg.t, now()) });
    case 'name': {
      player.name = safeName(msg.name);
      return send(player.ws, { type: 'name_set', name: player.name });
    }
    case 'join':
      if (msg.name) player.name = safeName(msg.name);
      if (player.joinCooldown && now() - player.joinCooldown < 1000) return;
      player.joinCooldown = now();
      return joinRoom(player, msg.room);
    case 'leave':
      leaveRoom(player);
      return send(player.ws, { type: 'left' });
    case 'state': {
      if (!player.room) return;
      const t = now();
      if (t - player.lastStateAt < 30) return;
      player.lastStateAt = t;
      // Valores limitados para impedir estados absurdos e pacotes malformados.
      player.x = Math.max(-500, Math.min(500, finite(msg.x, player.x)));
      player.y = Math.max(-20, Math.min(100, finite(msg.y, player.y)));
      player.z = Math.max(-500, Math.min(500, finite(msg.z, player.z)));
      player.yaw = finite(msg.yaw, player.yaw) % (Math.PI * 2);
      player.pitch = Math.max(-1.55, Math.min(1.55, finite(msg.pitch, player.pitch)));
      player.weapon = String(msg.weapon || player.weapon).slice(0, 24);
      player.lastState = {
        id: player.id, x: player.x, y: player.y, z: player.z,
        yaw: player.yaw, pitch: player.pitch, weapon: player.weapon,
        alive: player.alive, at: t
      };
      return;
    }
    case 'shoot': {
      if (!player.room || !player.alive) return;
      const t = now();
      if (t - player.lastShotAt < 120) return;
      player.lastShotAt = t;
      const room = rooms.get(player.room);
      const targetId = String(msg.targetId || '');
      const target = room && room.players.get(targetId);
      // O servidor valida frequência e alvo; a futura versão terá raycast autoritativo.
      if (target && target.id !== player.id && target.alive) {
        const damage = Math.max(1, Math.min(45, finite(msg.damage, 25)));
        target.hp = Math.max(0, target.hp - damage);
        if (target.hp === 0) {
          target.alive = false;
          target.deaths++;
          player.kills++;
          broadcast(room, { type: 'elimination', killerId: player.id, victimId: target.id,
            killerName: player.name, victimName: target.name });
          setTimeout(() => {
            if (room.players.has(target.id)) {
              target.hp = 100; target.alive = true;
              target.x = (Math.random() - 0.5) * 4; target.y = 0;
              target.z = (Math.random() - 0.5) * 4;
              broadcast(room, { type: 'respawn', player: publicPlayer(target) });
            }
          }, 2500);
        }
        send(target.ws, { type: 'hit', from: player.id, damage, hp: target.hp });
      }
      broadcast(room, { type: 'shot', shooterId: player.id, targetId: targetId || null }, player.id);
      return;
    }
    case 'chat': {
      if (!player.room) return;
      const text = String(msg.text || '').trim().slice(0, 160);
      if (!text) return;
      const t = now();
      if (t - player.lastChatAt < 700) return;
      player.lastChatAt = t;
      const room = rooms.get(player.room);
      return broadcast(room, { type: 'chat', id: player.id, name: player.name, text, at: t });
    }
    case 'scoreboard': {
      if (!player.room) return;
      const room = rooms.get(player.room);
      return send(player.ws, { type: 'scoreboard', players: [...room.players.values()]
        .map(publicPlayer).sort((a,b) => b.kills - a.kills) });
    }
    default:
      send(player.ws, { type: 'error', code: 'UNKNOWN_MESSAGE', message: 'Tipo de mensagem desconhecido.' });
  }
}

wss.on('connection', (ws) => {
  // Evita que conexões ociosas consumam recursos sem limite.
  if (clients.size >= MAX_ROOMS * MAX_PLAYERS_PER_ROOM) {
    ws.close(1013, 'server_full');
    return;
  }
  const id = crypto.randomUUID();
  const player = {
    id, ws, name: 'Player', room: null, team: 'blue',
    x: 0, y: 0, z: 0, yaw: 0, pitch: 0, hp: 100,
    kills: 0, deaths: 0, weapon: 'pistol', alive: true,
    lastStateAt: 0, lastShotAt: 0, lastChatAt: 0, isAlive: true
  };
  clients.set(id, player);
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  send(ws, {
    type: 'welcome', id, protocol: 1,
    limits: { rooms: MAX_ROOMS, playersPerRoom: MAX_PLAYERS_PER_ROOM, tickRate: TICK_RATE },
    rooms: [...rooms.values()].map(r => ({ code: r.code, players: r.players.size, capacity: MAX_PLAYERS_PER_ROOM }))
  });
  ws.on('message', data => handleMessage(player, data));
  ws.on('close', () => {
    leaveRoom(player, 'disconnected');
    clients.delete(id);
  });
  ws.on('error', () => {
    leaveRoom(player, 'error');
    clients.delete(id);
  });
});

const tick = setInterval(() => {
  for (const room of rooms.values()) {
    if (!room.players.size) continue;
    const states = [];
    for (const p of room.players.values()) {
      if (p.lastState) states.push(p.lastState);
    }
    if (states.length) broadcast(room, { type: 'states', players: states });
  }
}, Math.floor(1000 / TICK_RATE));

const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) { ws.terminate(); continue; }
    ws.isAlive = false;
    try { ws.ping(); } catch { ws.terminate(); }
  }
}, HEARTBEAT_MS);

function shutdown(signal) {
  console.log(`[server] ${signal}: encerrando...`);
  clearInterval(tick); clearInterval(heartbeat);
  for (const ws of wss.clients) {
    try { ws.close(1001, 'server_restart'); } catch {}
  }
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 5000).unref();
}
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));

server.listen(PORT, '0.0.0.0', () => {
  console.log(`[server] BLOCKEYE ARENA I ouvindo na porta ${PORT}`);
  console.log(`[server] ${MAX_ROOMS} salas x ${MAX_PLAYERS_PER_ROOM} jogadores; tick ${TICK_RATE} Hz`);
});
