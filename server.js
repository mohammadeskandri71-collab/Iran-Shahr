const express = require("express");
const http = require("http");
const WebSocket = require("ws");
const crypto = require("crypto");
const path = require("path");

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server, maxPayload: 2048 });
const players = new Map();

app.use(express.static(path.join(__dirname, "public")));
app.get("/health", (_req, res) => res.json({ ok: true, players: players.size }));

function cleanName(value) {
  return String(value || "بازیکن").replace(/[<>]/g, "").trim().slice(0, 18) || "بازیکن";
}

function snapshot() {
  return [...players.values()].map(p => ({
    id: p.id, name: p.name, x: p.x, z: p.z,
    rotation: p.rotation, inCar: p.inCar
  }));
}

function broadcast() {
  const data = JSON.stringify({ type: "snapshot", players: snapshot() });
  for (const ws of wss.clients) {
    if (ws.readyState === WebSocket.OPEN && ws.joined) ws.send(data);
  }
}

wss.on("connection", (ws) => {
  ws.id = crypto.randomUUID();
  ws.joined = false;

  ws.on("message", (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }
    if (!msg || typeof msg !== "object") return;

    if (msg.type === "join" && !ws.joined) {
      ws.joined = true;
      players.set(ws.id, {
        id: ws.id, name: cleanName(msg.name),
        x: 0, z: 0, rotation: 0, inCar: false
      });
      ws.send(JSON.stringify({
        type: "welcome", id: ws.id,
        players: snapshot().filter(p => p.id !== ws.id)
      }));
      broadcast();
      return;
    }

    if (msg.type === "chat" && ws.joined) {
      const now = Date.now();
      if (now - (ws.lastChatAt || 0) < 500) return;
      ws.lastChatAt = now;
      const text = String(msg.text || "").replace(/[<>]/g, "").trim().slice(0, 240);
      if (!text) return;
      const sender = players.get(ws.id);
      if (!sender) return;
      const packet = JSON.stringify({
        type: "chat", id: ws.id, name: sender.name, text, time: now
      });
      for (const client of wss.clients) {
        if (client.readyState === WebSocket.OPEN && client.joined) client.send(packet);
      }
      return;
    }

    if (msg.type === "state" && ws.joined) {
      const p = players.get(ws.id);
      if (!p) return;
      const x = Number(msg.x), z = Number(msg.z), rotation = Number(msg.rotation);
      if (![x, z, rotation].every(Number.isFinite)) return;
      p.x = Math.max(-180, Math.min(180, x));
      p.z = Math.max(-180, Math.min(180, z));
      p.rotation = Math.max(-1000, Math.min(1000, rotation));
      p.inCar = msg.inCar === true;
    }
  });

  ws.on("close", () => {
    players.delete(ws.id);
    broadcast();
  });
  ws.on("error", () => {
    players.delete(ws.id);
    broadcast();
  });
});

setInterval(broadcast, 100);
const port = process.env.PORT || 3000;
server.listen(port, "0.0.0.0", () => {
  console.log(`Iran Shahr Online listening on ${port}`);
});
