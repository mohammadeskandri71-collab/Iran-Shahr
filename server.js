
const express = require("express");
const http = require("http");
const WebSocket = require("ws");
const crypto = require("crypto");
const path = require("path");

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server, maxPayload: 2048 });

const players = new Map();
const sessions = new Map();

const HEARTBEAT_MS = 30000;
const SNAPSHOT_MS = 150;

app.use(express.static(path.join(__dirname, "public")));

app.get("/health", (_req, res) => {
  res.json({ ok: true, players: players.size });
});

function cleanName(value) {
  return String(value || "بازیکن")
    .replace(/[<>]/g, "")
    .trim()
    .slice(0, 18) || "بازیکن";
}

function cleanClientKey(value) {
  return String(value || "")
    .replace(/[^a-zA-Z0-9_-]/g, "")
    .slice(0, 80);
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

function broadcast() {
  const data = JSON.stringify({
    type: "snapshot",
    players: snapshot()
  });

  for (const ws of wss.clients) {
    if (ws.readyState === WebSocket.OPEN && ws.joined) {
      try {
        ws.send(data);
      } catch {}
    }
  }
}

function removePlayerIfOwned(ws) {
  const p = players.get(ws.id);

  if (p && p.ws === ws) {
    players.delete(ws.id);

    if (p.clientKey && sessions.get(p.clientKey) === ws) {
      sessions.delete(p.clientKey);
    }

    broadcast();
  }
}

wss.on("connection", ws => {
  ws.id = null;
  ws.clientKey = null;
  ws.joined = false;
  ws.isAlive = true;

  ws.on("pong", () => {
    ws.isAlive = true;
  });

  ws.on("message", raw => {
    let msg;

    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    if (!msg || typeof msg !== "object") return;

    if (msg.type === "join" && !ws.joined) {
      const clientKey = cleanClientKey(msg.clientKey);

      if (!clientKey) {
        ws.close(1008, "Missing client key");
        return;
      }

      const previousSocket = sessions.get(clientKey);

      if (previousSocket && previousSocket !== ws) {
        previousSocket.terminate();
      }

      const oldPlayer = [...players.values()]
        .find(p => p.clientKey === clientKey);

      const id = oldPlayer ? oldPlayer.id : crypto.randomUUID();

      ws.id = id;
      ws.clientKey = clientKey;
      ws.joined = true;

      sessions.set(clientKey, ws);

      const playerData = oldPlayer || {
        id,
        clientKey,
        x: 0,
        z: 0,
        rotation: 0,
        inCar: false
      };

      players.set(id, {
        ...playerData,
        id,
        clientKey,
        name: cleanName(msg.name),
        ws
      });

      ws.send(JSON.stringify({
        type: "welcome",
        id,
        players: snapshot().filter(p => p.id !== id)
      }));

      broadcast();
      return;
    }

    if (msg.type === "chat" && ws.joined) {
      const now = Date.now();

      if (now - (ws.lastChatAt || 0) < 500) return;
      ws.lastChatAt = now;

      const text = String(msg.text || "")
        .replace(/[<>]/g, "")
        .trim()
        .slice(0, 240);

      if (!text) return;

      const sender = players.get(ws.id);

      if (!sender || sender.ws !== ws) return;

      const packet = JSON.stringify({
        type: "chat",
        id: ws.id,
        messageId: String(
          msg.messageId || crypto.randomUUID()
        ).slice(0, 64),
        name: sender.name,
        text,
        time: now
      });

      for (const client of wss.clients) {
        if (
          client.readyState === WebSocket.OPEN &&
          client.joined
        ) {
          try {
            client.send(packet);
          } catch {}
        }
      }

      return;
    }

    if (msg.type === "state" && ws.joined) {
      const p = players.get(ws.id);

      if (!p || p.ws !== ws) return;

      const x = Number(msg.x);
      const z = Number(msg.z);
      const rotation = Number(msg.rotation);

      if (![x, z, rotation].every(Number.isFinite)) return;

      p.x = Math.max(-180, Math.min(180, x));
      p.z = Math.max(-180, Math.min(180, z));
      p.rotation = Math.max(-1000, Math.min(1000, rotation));
      p.inCar = msg.inCar === true;
    }
  });

  ws.on("close", () => removePlayerIfOwned(ws));
  ws.on("error", () => removePlayerIfOwned(ws));
});

function heartbeat() {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      removePlayerIfOwned(ws);
      ws.terminate();
      continue;
    }

    ws.isAlive = false;

    try {
      ws.ping();
    } catch {
      removePlayerIfOwned(ws);
      ws.terminate();
    }
  }
}

setInterval(heartbeat, HEARTBEAT_MS);
setInterval(broadcast, SNAPSHOT_MS);

const port = process.env.PORT || 3000;

server.listen(port, "0.0.0.0", () => {
  console.log(`Iran Shahr Online listening on ${port}`);
});
