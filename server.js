const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = Number(process.env.PORT || 8080);
const MAX_PAYLOAD_BYTES = 24 * 1024 * 1024; // 24 MB binary burst support

function buildIceServersFromEnv() {
  const servers = [];
  const stunUrl = (process.env.STUN_URL || "stun:stun.l.google.com:19302").trim();
  if (stunUrl) {
    servers.push({ urls: stunUrl.split(",").map((s) => s.trim()).filter(Boolean) });
  }
  const turnUrl = (process.env.TURN_URL || "").trim();
  if (turnUrl) {
    const turnEntry = { urls: turnUrl.split(",").map((s) => s.trim()).filter(Boolean) };
    if (process.env.TURN_USERNAME) turnEntry.username = process.env.TURN_USERNAME;
    if (process.env.TURN_CREDENTIAL) turnEntry.credential = process.env.TURN_CREDENTIAL;
    servers.push(turnEntry);
  }
  return servers;
}

/** @type {Map<string, Set<import("ws").WebSocket>>} */
const rooms = new Map();

function broadcastRoomPeers(room) {
  const peers = rooms.get(room);
  if (!peers) return;
  const peerIds = [];
  for (const client of peers) {
    if (client.readyState === 1 && client.deviceId) {
      peerIds.push(client.deviceId);
    }
  }
  const payload = JSON.stringify({ type: "peers", room, peers: peerIds });
  for (const client of peers) {
    if (client.readyState === 1) {
      client.send(payload);
    }
  }
}

const server = http.createServer((req, res) => {
  if (req.url === "/health" || req.url === "/") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(
      JSON.stringify({
        ok: true,
        service: "phonebridge-relay-server",
        activeRooms: rooms.size,
        uptimeSeconds: Math.round(process.uptime()),
      })
    );
    return;
  }

  if (req.url === "/ice-config") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ iceServers: buildIceServersFromEnv() }));
    return;
  }

  res.writeHead(404, { "Content-Type": "application/json" });
  res.end(JSON.stringify({ error: "Not found" }));
});

const wss = new WebSocketServer({
  server,
  maxPayload: MAX_PAYLOAD_BYTES,
  perMessageDeflate: false, // Disable compression for lowest-latency JPEG/video binary frames
});

wss.on("connection", (ws) => {
  ws.isAlive = true;
  ws.joinedRoom = null;
  ws.deviceId = "";

  ws.on("pong", () => {
    ws.isAlive = true;
  });

  ws.on("message", (data, isBinary) => {
    // Fast path: raw binary video frames & raw media/file chunks
    if (isBinary) {
      if (!ws.joinedRoom) return;
      const peers = rooms.get(ws.joinedRoom);
      if (!peers) return;
      for (const peer of peers) {
        if (peer !== ws && peer.readyState === 1) {
          peer.send(data, { binary: true });
        }
      }
      return;
    }

    // Control / signaling / JSON fallback path
    const text = data.toString("utf8");
    let msg;
    try {
      msg = JSON.parse(text);
    } catch {
      return;
    }

    if (msg.type === "ping") {
      if (ws.readyState === 1) {
        ws.send(JSON.stringify({ type: "pong", ts: Date.now() }));
      }
      return;
    }

    if (msg.type === "join" && msg.room) {
      const nextRoom = String(msg.room).trim().slice(0, 120);
      const devId = String(msg.deviceId || "").trim().slice(0, 80);
      if (!nextRoom) return;

      if (ws.joinedRoom && ws.joinedRoom !== nextRoom && rooms.has(ws.joinedRoom)) {
        rooms.get(ws.joinedRoom).delete(ws);
        if (rooms.get(ws.joinedRoom).size === 0) {
          rooms.delete(ws.joinedRoom);
        } else {
          broadcastRoomPeers(ws.joinedRoom);
        }
      }

      ws.joinedRoom = nextRoom;
      ws.deviceId = devId;
      if (!rooms.has(nextRoom)) rooms.set(nextRoom, new Set());
      rooms.get(nextRoom).add(ws);

      const iceServers = buildIceServersFromEnv();
      if (iceServers.length > 0 && ws.readyState === 1) {
        ws.send(JSON.stringify({ type: "ice_config", iceServers }));
      }
      broadcastRoomPeers(nextRoom);
      return;
    }

    const targetRoom = msg.room ? String(msg.room).trim() : ws.joinedRoom;
    if (!targetRoom) return;
    const peers = rooms.get(targetRoom);
    if (!peers) return;

    const targetDeviceId = msg.targetDeviceId ? String(msg.targetDeviceId) : "";
    for (const peer of peers) {
      if (peer === ws || peer.readyState !== 1) continue;
      if (targetDeviceId && peer.deviceId && peer.deviceId !== targetDeviceId) continue;
      peer.send(text);
    }
  });

  ws.on("close", () => {
    const room = ws.joinedRoom;
    if (room && rooms.has(room)) {
      rooms.get(room).delete(ws);
      if (rooms.get(room).size === 0) {
        rooms.delete(room);
      } else {
        broadcastRoomPeers(room);
      }
    }
  });
});

// Keep Render WebSocket connections alive across load balancer idle timeouts
const heartbeatInterval = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    try {
      ws.ping();
    } catch {}
  }
}, 25000);

wss.on("close", () => clearInterval(heartbeatInterval));

server.listen(PORT, () => {
  console.log(`PhoneBridge relay server listening on port ${PORT}`);
});
