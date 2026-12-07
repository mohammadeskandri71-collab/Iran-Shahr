
const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const crypto = require('crypto');
const path = require('path');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({
  server,
  maxPayload: 16 * 1024
});

const PORT = process.env.PORT || 3000;
const players = new Map();
const sessions = new Map();

const HEARTBEAT_MS = 30000;
const SNAPSHOT_MS = 150;

app.use(express.static(
  path.join(__dirname, 'public'),
  { extensions: ['html'] }
));

app.get('/health', (_req, res) => {
  res.json({
    ok: true,
    players: players.size
  });
});

function cleanName(value) {
  return String(value || 'بازیکن')
    .replace(/[<>\u0000-\u001f]/g, '')
    .trim()
    .slice(0, 18) || 'بازیکن';
}

function cleanClientKey(value) {
  return /^[a-zA-Z0-9._:-]{8,120}$/.test(
    String(value || '')
  ) ? String(value) : null;
}

function send(ws, data) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(data));
  }
}

function snapshot() {
  return [...players.values()].map(p => ({
    id: p.id,
    name: p.name,
    x: p.x,
    z: p.z,
    rotation: p.rotation,
    inCar: p.inCar
  }));
}

function broadcast(data, except = null) {
  const text = JSON.stringify(data);

  for (const client of wss.clients) {
    if (
      client !== except &&
      client.readyState === WebSocket.OPEN
    ) {
      client.send(text);
    }
  }
}

function removePlayer(ws) {
  const id = ws.playerId;
  if (!id) return;

  const player = players.get(id);

  if (player && player.ws === ws) {
    players.delete(id);

    if (sessions.get(player.clientKey) === id) {
      sessions.delete(player.clientKey);
    }

    broadcast({ type: 'leave', id });
  }

  ws.playerId = null;
}

wss.on('connection', ws => {
  ws.isAlive = true;
  ws.lastChatAt = 0;

  ws.on('pong', () => {
    ws.isAlive = true;
  });

  ws.on('message', raw => {
    let msg;

    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    if (!msg || typeof msg.type !== 'string') return;

    if (msg.type === 'join') {
      const clientKey = cleanClientKey(msg.clientKey);

      if (!clientKey) {
        send(ws, {
          type: 'error',
          message: 'کلید اتصال نامعتبر است'
        });
        return;
      }

      const oldId = sessions.get(clientKey);

      if (oldId) {
        const old = players.get(oldId);

        if (old) {
          send(old.ws, { type: 'replaced' });
          old.ws.close();
          players.delete(oldId);
        }
      }

      const id = crypto.randomUUID();

      const player = {
        id,
        ws,
        clientKey,
        name: cleanName(msg.name),
        x: 0,
        z: 0,
        rotation: 0,
        inCar: false
      };

      players.set(id, player);
      sessions.set(clientKey, id);
      ws.playerId = id;

      send(ws, {
        type: 'welcome',
        id,
        players: snapshot().filter(p => p.id !== id)
      });

      broadcast({
        type: 'join',
        player: {
          id,
          name: player.name,
          x: 0,
          z: 0,
          rotation: 0,
          inCar: false
        }
      }, ws);

      return;
    }

    const player =
      ws.playerId && players.get(ws.playerId);

    if (!player || player.ws !== ws) return;

    if (msg.type === 'state') {
      const x = Number(msg.x);
      const z = Number(msg.z);
      const rotation = Number(msg.rotation);

      if (
        ![x, z, rotation].every(Number.isFinite) ||
        Math.abs(x) > 1000 ||
        Math.abs(z) > 1000
      ) return;

      player.x = x;
      player.z = z;
      player.rotation = rotation;
      player.inCar = msg.inCar === true;

    } else if (msg.type === 'chat') {
      const now = Date.now();

      if (now - ws.lastChatAt < 500) return;

      ws.lastChatAt = now;

      const text = String(msg.text || '')
        .replace(/[\u0000-\u0008\u000b\u000c\u000e-\u001f]/g, '')
        .trim()
        .slice(0, 240);

      if (text) {
        broadcast({
          type: 'chat',
          id: player.id,
          name: player.name,
          text,
          messageId: String(msg.messageId || '').slice(0, 80)
        });
      }
    }
  });

  ws.on('close', () => removePlayer(ws));
  ws.on('error', () => removePlayer(ws));
});

const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) {
      removePlayer(ws);
      ws.terminate();
      continue;
    }

    ws.isAlive = false;
    ws.ping();
  }
}, HEARTBEAT_MS);

const updates = setInterval(() => {
  broadcast({
    type: 'state',
    players: snapshot()
  });
}, SNAPSHOT_MS);

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Iran Shahr server listening on ${PORT}`);
});

function shutdown() {
  clearInterval(heartbeat);
  clearInterval(updates);
  server.close(() => process.exit(0));
}

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
