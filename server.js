const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = Number(process.env.PORT || 8080);
const MAX_PAYLOAD_BYTES = 24 * 1024 * 1024; // 24 MB binary burst support

function cleanEnvValue(raw) {
  return String(raw || "").trim().replace(/^["']|["']$/g, "").trim();
}

function buildIceServersFromEnv() {
  const servers = [];
  const rawStun = cleanEnvValue(process.env.STUN_URL);
  const stunUrls = (rawStun || "stun:stun.l.google.com:19302")
    .split(",")
    .map((s) => cleanEnvValue(s))
    .filter(Boolean);
  if (!stunUrls.includes("stun:stun.l.google.com:19302")) {
    stunUrls.unshift("stun:stun.l.google.com:19302");
  }
  servers.push({ urls: stunUrls });

  const rawTurn = cleanEnvValue(process.env.TURN_URL);
  if (rawTurn) {
    const turnUrls = rawTurn
      .split(",")
      .map((s) => cleanEnvValue(s))
      .filter(Boolean);
    if (turnUrls.length > 0) {
      const turnEntry = { urls: turnUrls };
      const turnUser = cleanEnvValue(process.env.TURN_USERNAME);
      const turnPass = cleanEnvValue(process.env.TURN_CREDENTIAL || process.env.TURN_PASSWORD);
      if (turnUser) turnEntry.username = turnUser;
      if (turnPass) turnEntry.credential = turnPass;
      servers.push(turnEntry);
    }
  }
  return servers;
}

/** @type {Map<string, Set<import("ws").WebSocket>>} */
const rooms = new Map();

function broadcastRoomPeers(room) {
  const peers = rooms.get(room);
  if (!peers) return;
  const peerIds = [];
  const seen = new Set();
  for (const client of peers) {
    if (client.readyState === 1 && client.deviceId && !seen.has(client.deviceId)) {
      seen.add(client.deviceId);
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
    const hasTurn = Boolean(cleanEnvValue(process.env.TURN_URL));
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(
      JSON.stringify({
        ok: true,
        service: "phonebridge-relay-server",
        activeRooms: rooms.size,
        uptimeSeconds: Math.round(process.uptime()),
        stunConfigured: true,
        turnConfigured: hasTurn,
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
    ws.isAlive = true;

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

      if (!rooms.has(nextRoom)) rooms.set(nextRoom, new Set());
      const roomSet = rooms.get(nextRoom);

      // Evict stale duplicate socket for the same deviceId (e.g. Wi-Fi -> Mobile Data switch)
      if (devId) {
        for (const existing of [...roomSet]) {
          if (existing !== ws && existing.deviceId === devId) {
            roomSet.delete(existing);
            try {
              existing.joinedRoom = null;
              existing.terminate();
            } catch {}
          }
        }
      }

      ws.joinedRoom = nextRoom;
      ws.deviceId = devId;
      roomSet.add(ws);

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

// Keep Render & mobile carrier CGNAT WebSocket connections alive every 15s
const heartbeatInterval = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      try {
        ws.terminate();
      } catch {}
      continue;
    }
    ws.isAlive = false;
    try {
      ws.ping();
    } catch {}
  }
}, 15000);

wss.on("close", () => clearInterval(heartbeatInterval));

server.listen(PORT, () => {
  console.log(`PhoneBridge relay server listening on port ${PORT}`);
});
