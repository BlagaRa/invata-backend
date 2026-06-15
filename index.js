const express = require('express');
const http = require('http');
const WebSocket = require('ws');

const PORT = process.env.PORT || 3000;
const FRONTEND_ORIGIN = process.env.FRONTEND_ORIGIN || '*';
const MAX_ITEMS = 300;
const MAX_IMAGE_BYTES = 5 * 1024 * 1024;

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server, clientTracking: true });

const rooms = new Map();

function getRoom(roomId) {
  if (!rooms.has(roomId)) {
    rooms.set(roomId, { items: [], clients: new Set() });
  }
  return rooms.get(roomId);
}

function safeParse(data) {
  try {
    return JSON.parse(data);
  } catch {
    return null;
  }
}

function broadcast(room, payload) {
  const message = JSON.stringify(payload);
  for (const client of room.clients) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(message);
    }
  }
}

function trimRoom(room) {
  if (room.items.length > MAX_ITEMS) {
    room.items = room.items.slice(-MAX_ITEMS);
  }
}

function estimateBase64Bytes(base64) {
  const comma = base64.indexOf(',');
  const data = comma >= 0 ? base64.slice(comma + 1) : base64;
  return Math.floor((data.length * 3) / 4);
}

function findItem(room, id) {
  return room.items.find((entry) => entry.id === id);
}

function collectDescendants(room, rootId) {
  const ids = new Set([rootId]);
  let changed = true;

  while (changed) {
    changed = false;
    for (const item of room.items) {
      if (item.parentId && ids.has(item.parentId) && !ids.has(item.id)) {
        ids.add(item.id);
        changed = true;
      }
    }
  }

  return ids;
}

function normalizeItem(raw) {
  if (!raw || !raw.id || !raw.kind) return null;

  const item = {
    id: String(raw.id).slice(0, 80),
    kind: raw.kind,
    createdAt: Number(raw.createdAt) || Date.now(),
    parentId: raw.parentId ? String(raw.parentId).slice(0, 80) : null,
  };

  if (item.kind === 'text') {
    if (typeof raw.text !== 'string') return null;
    item.text = raw.text.slice(0, 10000);
  } else if (item.kind === 'image') {
    if (typeof raw.dataUrl !== 'string' || !raw.dataUrl.startsWith('data:image/')) return null;
    if (estimateBase64Bytes(raw.dataUrl) > MAX_IMAGE_BYTES) return { error: 'Imaginea este prea mare (max 5MB).' };
    item.dataUrl = raw.dataUrl;
  } else {
    return null;
  }

  return item;
}

app.use((_req, res, next) => {
  res.setHeader('Access-Control-Allow-Origin', FRONTEND_ORIGIN);
  res.setHeader('Access-Control-Allow-Methods', 'GET, OPTIONS');
  next();
});

app.get('/health', (_req, res) => {
  res.json({ ok: true });
});

wss.on('connection', (ws, req) => {
  const url = new URL(req.url, `http://${req.headers.host}`);
  const roomId = (url.searchParams.get('room') || 'default').slice(0, 64);
  const room = getRoom(roomId);

  room.clients.add(ws);
  ws.roomId = roomId;
  ws.isAlive = true;

  ws.send(JSON.stringify({ type: 'sync', items: room.items, room: roomId }));

  ws.on('pong', () => {
    ws.isAlive = true;
  });

  ws.on('message', (raw) => {
    const msg = safeParse(raw);
    if (!msg || !msg.type) return;

    if (msg.type === 'add') {
      const normalized = normalizeItem(msg.item);
      if (!normalized) return;

      if (normalized.error) {
        ws.send(JSON.stringify({ type: 'error', message: normalized.error }));
        return;
      }

      if (normalized.parentId && !findItem(room, normalized.parentId)) {
        ws.send(JSON.stringify({ type: 'error', message: 'Postarea la care răspunzi nu mai există.' }));
        return;
      }

      room.items.push(normalized);
      trimRoom(room);
      broadcast(room, { type: 'add', item: normalized });
      return;
    }

    if (msg.type === 'delete') {
      const { id } = msg;
      if (!id || !findItem(room, id)) return;

      const ids = collectDescendants(room, id);
      room.items = room.items.filter((entry) => !ids.has(entry.id));
      broadcast(room, { type: 'delete', ids: [...ids] });
    }
  });

  ws.on('close', () => {
    room.clients.delete(ws);
    if (room.clients.size === 0 && room.items.length === 0) {
      rooms.delete(roomId);
    }
  });
});

const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, 30000);

wss.on('close', () => clearInterval(heartbeat));

server.listen(PORT, () => {
  console.log(`Backend running on port ${PORT}`);
});
