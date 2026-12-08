
const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const crypto = require('crypto');
const path = require('path');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server, maxPayload: 16 * 1024 });

const PORT = process.env.PORT || 3000;
const players = new Map();
const sessions = new Map();
const alliances = new Map();
const wallets = new Map();

const HEARTBEAT_MS = 30000;
const SNAPSHOT_MS = 150;

app.use(express.static(path.join(__dirname, 'public'), { extensions: ['html'] }));

app.get('/health', (_req, res) => {
  res.json({ ok: true, players: players.size });
});

function cleanName(value) {
  return String(value || 'بازیکن')
    .replace(/[<>\u0000-\u001f]/g, '')
    .trim()
    .slice(0, 18) || 'بازیکن';
}

function cleanClientKey(value) {
  return /^[a-zA-Z0-9._:-]{8,120}$/.test(String(value || ''))
    ? String(value)
    : null;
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

function cleanWallet(value, fallback = 500) {
  const n = Number(value);
  return Number.isFinite(n)
    ? Math.max(0, Math.min(100000000, Math.floor(n)))
    : fallback;
}

function broadcast(data, except = null) {
  const text = JSON.stringify(data);

  for (const client of wss.clients) {
    if (client !== except && client.readyState === WebSocket.OPEN) {
      client.send(text);
    }
  }
}

function allianceView(a) {
  return {
    id: a.id,
    name: a.name,
    leader: a.leader,
    members: a.members.map(m => ({
      id: m.id,
      name: m.name
    })),
    memberCount: a.members.length
  };
}

function sendAllianceList(ws) {
  const player = ws.playerId && players.get(ws.playerId);
  const own = player?.allianceId
    ? alliances.get(player.allianceId)
    : null;

  send(ws, {
    type: 'allianceList',
    own: own ? allianceView(own) : null,
    alliances: [...alliances.values()].map(allianceView)
  });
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

    for (const a of alliances.values()) {
      const member = a.members.find(
        m => m.clientKey === player.clientKey
      );

      if (member) member.online = false;
    }

    broadcast({ type: 'leave', id });

    for (const client of wss.clients) {
      if (client.readyState === WebSocket.OPEN) {
        sendAllianceList(client);
      }
    }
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

      if (!wallets.has(clientKey)) {
        wallets.set(clientKey, cleanWallet(msg.wallet, 500));
      }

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

      for (const a of alliances.values()) {
        const member = a.members.find(
          m => m.clientKey === clientKey
        );

        if (member) {
          member.online = true;
          member.id = id;
          player.allianceId = a.id;
        }
      }

      send(ws, {
        type: 'welcome',
        id,
        money: wallets.get(clientKey) ?? 500,
        players: snapshot().filter(p => p.id !== id)
      });

      sendAllianceList(ws);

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

    const player = ws.playerId && players.get(ws.playerId);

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

      if (Number.isFinite(Number(msg.money))) {
        wallets.set(player.clientKey, cleanWallet(msg.money));
      }

    } else if (msg.type === 'transfer') {
      const targetId = String(msg.targetId || '');
      const target = players.get(targetId);
      const amount = Number(msg.amount);

      if (!target || target.id === player.id) {
        send(ws, {
          type: 'transferResult',
          ok: false,
          message: 'بازیکن انتخاب‌شده در دسترس نیست.',
          money: wallets.get(player.clientKey) ?? 500
        });
        return;
      }

      if (!Number.isInteger(amount) || amount < 1 || amount > 100000) {
        send(ws, {
          type: 'transferResult',
          ok: false,
          message: 'مبلغ انتقال معتبر نیست.',
          money: wallets.get(player.clientKey) ?? 500
        });
        return;
      }

      const distance = Math.hypot(
        player.x - target.x,
        player.z - target.z
      );

      if (distance > 10) {
        send(ws, {
          type: 'transferResult',
          ok: false,
          message: 'برای انتقال باید حداکثر ۱۰ متر به دوستت نزدیک باشی.',
          money: wallets.get(player.clientKey) ?? 500
        });
        return;
      }

      const fromMoney = wallets.get(player.clientKey) ?? 500;
      const toMoney = wallets.get(target.clientKey) ?? 500;

      if (fromMoney < amount) {
        send(ws, {
          type: 'transferResult',
          ok: false,
          message: 'موجودی کافی نداری.',
          money: fromMoney
        });
        return;
      }

      wallets.set(player.clientKey, fromMoney - amount);
      wallets.set(target.clientKey, toMoney + amount);

      send(ws, {
        type: 'transferResult',
        ok: true,
        message: `${amount} سکه به ${target.name} فرستادی.`,
        money: fromMoney - amount
      });

      send(target.ws, {
        type: 'transferReceived',
        from: player.name,
        amount,
        money: toMoney + amount
      });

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

    } else if (msg.type === 'alliance:list') {
      sendAllianceList(ws);

    } else if (msg.type === 'alliance:create') {
      const name = String(msg.name || '')
        .replace(/[<>\\u0000-\\u001f]/g, '')
        .trim()
        .slice(0, 18);

      if (player.allianceId) {
        send(ws, {
          type: 'allianceResult',
          ok: false,
          message: 'شما هم‌اکنون عضو یک اتحاد هستید.'
        });
        return;
      }

      if (!name) {
        send(ws, {
          type: 'allianceResult',
          ok: false,
          message: 'نام اتحاد را وارد کن.'
        });
        return;
      }

      if ([...alliances.values()].some(
        a => a.name.toLowerCase() === name.toLowerCase()
      )) {
        send(ws, {
          type: 'allianceResult',
          ok: false,
          message: 'این نام اتحاد قبلاً انتخاب شده است.'
        });
        return;
      }

      const id = crypto.randomUUID();

      const a = {
        id,
        name,
        leader: player.id,
        members: [{
          id: player.id,
          clientKey: player.clientKey,
          name: player.name,
          online: true
        }],
        messages: []
      };

      alliances.set(id, a);
      player.allianceId = id;

      send(ws, {
        type: 'allianceResult',
        ok: true,
        message: 'اتحاد ساخته شد.'
      });

      for (const client of wss.clients) {
        if (client.readyState === WebSocket.OPEN) {
          sendAllianceList(client);
        }
      }

    } else if (msg.type === 'alliance:join') {
      const a = alliances.get(String(msg.id || ''));

      if (!a) {
        send(ws, {
          type: 'allianceResult',
          ok: false,
          message: 'این اتحاد دیگر وجود ندارد.'
        });
        return;
      }

      if (player.allianceId) {
        send(ws, {
          type: 'allianceResult',
          ok: false,
          message: 'ابتدا باید از اتحاد فعلی خارج شوی.'
        });
        return;
      }

      if (a.members.length >= 30) {
        send(ws, {
          type: 'allianceResult',
          ok: false,
          message: 'ظرفیت اتحاد تکمیل است.'
        });
        return;
      }

      a.members.push({
        id: player.id,
        clientKey: player.clientKey,
        name: player.name,
        online: true
      });

      player.allianceId = a.id;

      send(ws, {
        type: 'allianceResult',
        ok: true,
        message: 'به اتحاد پیوستی.'
      });

      for (const client of wss.clients) {
        if (client.readyState === WebSocket.OPEN) {
          sendAllianceList(client);
        }
      }

    } else if (msg.type === 'alliance:leave') {
      const a = player.allianceId && alliances.get(player.allianceId);

      if (a) {
        a.members = a.members.filter(
          m => m.clientKey !== player.clientKey
        );

        player.allianceId = null;

        if (!a.members.length) {
          alliances.delete(a.id);
        } else if (a.leader === player.id) {
          a.leader = a.members[0].id;
        }
      }

      send(ws, {
        type: 'allianceResult',
        ok: true,
        message: 'از اتحاد خارج شدی.'
      });

      for (const client of wss.clients) {
        if (client.readyState === WebSocket.OPEN) {
          sendAllianceList(client);
        }
      }

    } else if (msg.type === 'alliance:chat') {
      const a = player.allianceId && alliances.get(player.allianceId);

      const text = String(msg.text || '')
        .replace(/[\\u0000-\\u001f]/g, '')
        .trim()
        .slice(0, 180);

      if (a && text) {
        a.messages.push({
          name: player.name,
          text,
          at: Date.now()
        });

        if (a.messages.length > 30) a.messages.shift();

        for (const client of wss.clients) {
          const cp = client.playerId && players.get(client.playerId);

          if (cp && cp.allianceId === a.id) {
            send(client, {
              type: 'allianceChat',
              name: player.name,
              text
            });
          }
        }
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
