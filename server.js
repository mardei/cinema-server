const express = require('express');
const http = require('http');
const os = require('os');
const path = require('path');
const fs = require('fs');
const crypto = require('crypto');
const { execFile, spawn } = require('child_process');
const { WebSocketServer, WebSocket } = require('ws');

const SINGLE_ROOM_ID = 'cinema-dos-primos';
const SINGLE_ROOM_NAME = 'Cinema Dos Primos';
const MAX_ACCESS_HISTORY = 100;
const AUDIO_HELPER_PATH = path.join(__dirname, 'native', 'AppAudioCapture.exe');

function getLanUrls(port) {
  const interfaces = os.networkInterfaces();
  const urls = [];
  for (const entries of Object.values(interfaces)) {
    if (!entries) continue;
    for (const entry of entries) {
      if (entry.family === 'IPv4' && !entry.internal) {
        urls.push(`http://${entry.address}:${port}`);
      }
    }
  }
  return urls;
}

function sendJson(ws, payload) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(payload));
  }
}

function sanitizeDisplayName(name, fallback) {
  if (typeof name !== 'string') return fallback;
  const trimmed = name.trim().slice(0, 32);
  return trimmed || fallback;
}

function isLoopbackAddress(remoteAddress) {
  if (!remoteAddress) return false;
  return (
    remoteAddress === '127.0.0.1' ||
    remoteAddress === '::1' ||
    remoteAddress === '::ffff:127.0.0.1'
  );
}

function isDirectLocalhost(req) {
  if (!req || !req.socket) return false;
  if (!isLoopbackAddress(req.socket.remoteAddress)) return false;
  const headers = req.headers || {};
  if (headers['x-forwarded-for'] || headers['cf-connecting-ip'] || headers['x-real-ip']) {
    return false;
  }
  return true;
}

function hasAudioHelper() {
  return process.platform === 'win32' && fs.existsSync(AUDIO_HELPER_PATH);
}

function listOpenAudioApps() {
  return new Promise((resolve) => {
    if (!hasAudioHelper()) {
      resolve({ supported: false, apps: [] });
      return;
    }

    execFile(AUDIO_HELPER_PATH, ['--list'], { timeout: 3500, windowsHide: true }, (err, stdout) => {
      if (err) {
        resolve({ supported: true, apps: [], error: err.message });
        return;
      }
      try {
        const parsed = JSON.parse(stdout.trim() || '[]');
        const apps = Array.isArray(parsed)
          ? parsed.sort((a, b) => String(a.name).localeCompare(String(b.name)))
          : [];
        resolve({ supported: true, apps });
      } catch {
        resolve({ supported: true, apps: [] });
      }
    });
  });
}

function createServerApp() {
  const app = express();
  const server = http.createServer(app);
  const wss = new WebSocketServer({ noServer: true });
  const audioWss = new WebSocketServer({ noServer: true });
  const activeAudioProcesses = new Set();
  let keepAliveProcess = null;

  const room = {
    id: SINGLE_ROOM_ID,
    name: SINGLE_ROOM_NAME,
    hostId: null,
    hostName: 'Anfitrião',
    hostSocket: null,
    isSharing: false,
    viewers: new Map(),
    accessHistory: [],
  };

  const publicDir = path.join(__dirname, 'public');

  app.use('/api', (req, res, next) => {
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Access-Control-Allow-Methods', 'GET, OPTIONS');
    res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
    if (req.method === 'OPTIONS') {
      return res.sendStatus(204);
    }
    return next();
  });

  if (fs.existsSync(publicDir)) {
    app.use(express.static(publicDir));
  }
  app.use(express.static(__dirname));

  app.get('/api/info', (req, res) => {
    const address = server.address();
    const port = typeof address === 'object' && address ? address.port : Number(process.env.PORT || 3000);
    const localHost = isDirectLocalhost(req);

    res.json({
      port,
      roomId: room.id,
      roomName: room.name,
      sharePath: '/assistir',
      lanUrls: localHost ? getLanUrls(port) : [],
      isDirectLocalhost: localHost,
      hostOnline: Boolean(room.hostSocket),
      isSharing: room.isSharing,
      viewerCount: room.viewers.size,
      perAppAudioSupported: localHost && hasAudioHelper(),
      windowGuardSupported: localHost && hasAudioHelper(),
    });
  });

  app.get('/api/room', (_req, res) => {
    res.json({
      exists: true,
      roomId: room.id,
      name: room.name,
      hostOnline: Boolean(room.hostSocket),
      hostName: room.hostName,
      isSharing: room.isSharing,
      viewerCount: room.viewers.size,
      windowGuardActive: Boolean(keepAliveProcess),
    });
  });

  app.get('/api/audio-apps', async (req, res) => {
    if (!isDirectLocalhost(req)) {
      return res.status(403).json({ supported: false, apps: [], message: 'Acesso permitido apenas localmente.' });
    }
    const result = await listOpenAudioApps();
    return res.json(result);
  });

  app.get(['/assistir', '/cinema-dos-primos', '/sala/:roomId'], (_req, res) => {
    const publicIndexPath = path.join(publicDir, 'index.html');
    const rootIndexPath = path.join(__dirname, 'index.html');
    if (fs.existsSync(publicIndexPath)) {
      res.sendFile(publicIndexPath);
    } else if (fs.existsSync(rootIndexPath)) {
      res.sendFile(rootIndexPath);
    } else {
      res.send('Cinema Dos Primos - Host Server Running');
    }
  });

  server.on('upgrade', (request, socket, head) => {
    let reqUrl;
    try {
      reqUrl = new URL(request.url, 'http://localhost');
    } catch {
      socket.destroy();
      return;
    }

    if (reqUrl.pathname === '/ws') {
      wss.handleUpgrade(request, socket, head, (ws) => {
        wss.emit('connection', ws, request);
      });
      return;
    }

    if (reqUrl.pathname === '/ws-audio') {
      if (!isDirectLocalhost(request) || !hasAudioHelper()) {
        socket.write('HTTP/1.1 403 Forbidden\r\n\r\n');
        socket.destroy();
        return;
      }

      audioWss.handleUpgrade(request, socket, head, (ws) => {
        audioWss.emit('connection', ws, request, reqUrl);
      });
      return;
    }

    socket.destroy();
  });

  audioWss.on('connection', (ws, _request, reqUrl) => {
    const pid = Number(reqUrl.searchParams.get('pid'));
    if (!Number.isInteger(pid) || pid <= 0) {
      ws.close(1008, 'Invalid PID');
      return;
    }

    const child = spawn(AUDIO_HELPER_PATH, [String(pid)], {
      stdio: ['ignore', 'pipe', 'pipe'],
      windowsHide: true,
    });
    activeAudioProcesses.add(child);

    let stderrBuf = '';
    child.stderr.on('data', (chunk) => {
      stderrBuf += chunk.toString();
    });

    child.stdout.on('data', (chunk) => {
      if (ws.readyState === WebSocket.OPEN) {
        ws.send(chunk, { binary: true });
      }
    });

    const cleanup = () => {
      activeAudioProcesses.delete(child);
      if (!child.killed) {
        child.kill();
      }
    };

    child.on('exit', (code) => {
      activeAudioProcesses.delete(child);
      if (ws.readyState === WebSocket.OPEN) {
        ws.close(code === 0 ? 1000 : 1011, stderrBuf.trim().slice(0, 100) || 'Audio capture ended');
      }
    });

    ws.on('close', cleanup);
    ws.on('error', cleanup);
  });

  function stopWindowKeepAlive() {
    if (!keepAliveProcess) return;
    const proc = keepAliveProcess;
    keepAliveProcess = null;
    try {
      if (proc.stdin && !proc.stdin.destroyed) {
        proc.stdin.end();
      }
    } catch {}
    try {
      if (!proc.killed) {
        proc.kill();
      }
    } catch {}
  }

  function startWindowKeepAlive({ hwnd = 0, pid = 0, title = '' } = {}) {
    stopWindowKeepAlive();
    if (!hasAudioHelper()) return false;

    const args = ['--keep-alive'];
    if (Number.isInteger(hwnd) && hwnd > 0) {
      args.push('--hwnd', String(hwnd));
    }
    if (Number.isInteger(pid) && pid > 0) {
      args.push('--pid', String(pid));
    }
    if (typeof title === 'string' && title.trim()) {
      args.push('--title', title.trim().slice(0, 120));
    }

    const child = spawn(AUDIO_HELPER_PATH, args, {
      stdio: ['pipe', 'ignore', 'pipe'],
      windowsHide: true,
    });
    keepAliveProcess = child;

    child.on('exit', () => {
      if (keepAliveProcess === child) {
        keepAliveProcess = null;
      }
    });
    child.on('error', () => {
      if (keepAliveProcess === child) {
        keepAliveProcess = null;
      }
    });

    return true;
  }

  function pushAccessEvent(event) {
    const entry = {
      id: crypto.randomUUID(),
      timestamp: Date.now(),
      ...event,
    };
    room.accessHistory.unshift(entry);
    if (room.accessHistory.length > MAX_ACCESS_HISTORY) {
      room.accessHistory.length = MAX_ACCESS_HISTORY;
    }
    sendJson(room.hostSocket, {
      type: 'access-event',
      entry,
      viewerCount: room.viewers.size,
    });
  }

  function broadcastToViewers(payload) {
    for (const viewer of room.viewers.values()) {
      sendJson(viewer.socket, payload);
    }
  }

  function broadcastViewerCount() {
    const payload = { type: 'viewer-count', viewerCount: room.viewers.size };
    sendJson(room.hostSocket, payload);
    broadcastToViewers(payload);
  }

  function detachClient(ws) {
    const meta = ws.clientMeta;
    if (!meta) return;

    if (meta.role === 'host' && room.hostSocket === ws) {
      stopWindowKeepAlive();
      room.hostSocket = null;
      room.hostId = null;
      room.isSharing = false;
      broadcastToViewers({
        type: 'stream-status',
        hostOnline: false,
        isSharing: false,
        message: 'O anfitrião saiu temporariamente.',
      });
    } else if (meta.role === 'viewer' && room.viewers.has(meta.clientId)) {
      room.viewers.delete(meta.clientId);
      sendJson(room.hostSocket, {
        type: 'viewer-left',
        viewerId: meta.clientId,
        viewerName: meta.name,
        viewerCount: room.viewers.size,
      });
      pushAccessEvent({
        action: 'left',
        viewerId: meta.clientId,
        viewerName: meta.name,
      });
      broadcastViewerCount();
    }

    ws.clientMeta = null;
  }

  wss.on('connection', (ws, request) => {
    ws.isAlive = true;
    ws.clientMeta = null;
    ws.isLocal = isDirectLocalhost(request);

    ws.on('pong', () => {
      ws.isAlive = true;
    });

    ws.on('message', (rawData) => {
      let msg;
      try {
        msg = JSON.parse(rawData.toString());
      } catch {
        sendJson(ws, { type: 'error', code: 'INVALID_JSON', message: 'Mensagem inválida.' });
        return;
      }

      if (!msg || typeof msg.type !== 'string') {
        sendJson(ws, { type: 'error', code: 'INVALID_MESSAGE', message: 'Tipo de mensagem ausente.' });
        return;
      }

      switch (msg.type) {
        case 'join-host':
        case 'create-room': {
          detachClient(ws);

          if (room.hostSocket && room.hostSocket !== ws) {
            stopWindowKeepAlive();
            const oldHost = room.hostSocket;
            oldHost.clientMeta = null;
            sendJson(oldHost, {
              type: 'error',
              code: 'HOST_REPLACED',
              message: 'Outra conexão assumiu a transmissão.',
            });
            oldHost.close(1000, 'Host replaced');
          }

          const hostId = `host-${crypto.randomUUID()}`;
          const hostName = sanitizeDisplayName(msg.name, 'Anfitrião');

          room.hostId = hostId;
          room.hostName = hostName;
          room.hostSocket = ws;
          room.isSharing = false;
          ws.clientMeta = { roomId: room.id, role: 'host', clientId: hostId, name: hostName };

          const waitingViewers = Array.from(room.viewers.values()).map((v) => ({
            viewerId: v.id,
            viewerName: v.name,
            joinedAt: v.joinedAt,
          }));

          sendJson(ws, {
            type: 'host-ready',
            roomId: room.id,
            roomName: room.name,
            hostId,
            hostName,
            viewerCount: room.viewers.size,
            viewers: waitingViewers,
            accessHistory: room.accessHistory,
          });

          broadcastToViewers({
            type: 'stream-status',
            hostOnline: true,
            hostName: room.hostName,
            isSharing: false,
          });
          break;
        }

        case 'join-viewer':
        case 'join-room': {
          detachClient(ws);
          const viewerId = `viewer-${crypto.randomUUID()}`;
          const viewerName = sanitizeDisplayName(msg.name, `Primo ${room.viewers.size + 1}`);
          const joinedAt = Date.now();

          room.viewers.set(viewerId, { id: viewerId, name: viewerName, joinedAt, socket: ws });
          ws.clientMeta = { roomId: room.id, role: 'viewer', clientId: viewerId, name: viewerName };

          sendJson(ws, {
            type: 'room-joined',
            roomId: room.id,
            roomName: room.name,
            viewerId,
            viewerName,
            hostOnline: Boolean(room.hostSocket),
            hostName: room.hostName,
            isSharing: room.isSharing,
            viewerCount: room.viewers.size,
          });

          sendJson(room.hostSocket, {
            type: 'viewer-joined',
            viewerId,
            viewerName,
            viewerCount: room.viewers.size,
          });

          pushAccessEvent({
            action: 'joined',
            viewerId,
            viewerName,
          });

          broadcastViewerCount();
          break;
        }

        case 'update-name': {
          const meta = ws.clientMeta;
          if (!meta) return;
          const prevName = meta.name;
          const nextName = sanitizeDisplayName(msg.name, prevName);
          if (nextName === prevName) return;

          meta.name = nextName;
          if (meta.role === 'host') {
            room.hostName = nextName;
          } else if (meta.role === 'viewer' && room.viewers.has(meta.clientId)) {
            room.viewers.get(meta.clientId).name = nextName;
            pushAccessEvent({
              action: 'renamed',
              viewerId: meta.clientId,
              prevName,
              viewerName: nextName,
            });
          }
          break;
        }

        case 'clear-access-history': {
          const meta = ws.clientMeta;
          if (!meta || meta.role !== 'host' || room.hostSocket !== ws) return;
          room.accessHistory = [];
          sendJson(ws, { type: 'access-history-cleared' });
          break;
        }

        case 'host-status': {
          const meta = ws.clientMeta;
          if (!meta || meta.role !== 'host' || room.hostSocket !== ws) return;

          room.isSharing = Boolean(msg.isSharing);
          if (!room.isSharing) {
            stopWindowKeepAlive();
          }
          broadcastToViewers({
            type: 'stream-status',
            hostOnline: true,
            hostName: room.hostName,
            isSharing: room.isSharing,
          });
          break;
        }

        case 'window-guard-start': {
          const meta = ws.clientMeta;
          if (!meta || meta.role !== 'host' || room.hostSocket !== ws) return;

          const active = startWindowKeepAlive({
            hwnd: Number(msg.hwnd) || 0,
            pid: Number(msg.pid) || 0,
            title: typeof msg.title === 'string' ? msg.title : '',
          });
          sendJson(ws, {
            type: 'window-guard-status',
            active,
          });
          break;
        }

        case 'window-guard-stop': {
          const meta = ws.clientMeta;
          if (!meta || meta.role !== 'host' || room.hostSocket !== ws) return;

          stopWindowKeepAlive();
          sendJson(ws, {
            type: 'window-guard-status',
            active: false,
          });
          break;
        }

        case 'offer':
        case 'answer':
        case 'ice-candidate': {
          const meta = ws.clientMeta;
          if (!meta) return;

          if (meta.role === 'host' && room.hostSocket === ws) {
            const targetViewer = room.viewers.get(msg.targetId);
            if (!targetViewer) return;
            sendJson(targetViewer.socket, {
              type: msg.type,
              fromId: meta.clientId,
              sdp: msg.sdp,
              candidate: msg.candidate,
            });
          } else if (meta.role === 'viewer' && room.hostSocket) {
            sendJson(room.hostSocket, {
              type: msg.type,
              fromId: meta.clientId,
              sdp: msg.sdp,
              candidate: msg.candidate,
            });
          }
          break;
        }

        case 'leave-room': {
          detachClient(ws);
          break;
        }

        default:
          sendJson(ws, { type: 'error', code: 'UNKNOWN_TYPE', message: `Evento desconhecido: ${msg.type}` });
      }
    });

    ws.on('close', () => {
      detachClient(ws);
    });

    ws.on('error', () => {
      detachClient(ws);
    });
  });

  const heartbeatInterval = setInterval(() => {
    for (const client of wss.clients) {
      if (!client.isAlive) {
        client.terminate();
        continue;
      }
      client.isAlive = false;
      client.ping();
    }
  }, 30000);
  heartbeatInterval.unref();

  server.on('close', () => {
    clearInterval(heartbeatInterval);
    stopWindowKeepAlive();
    for (const child of activeAudioProcesses) {
      if (!child.killed) child.kill();
    }
    activeAudioProcesses.clear();
    audioWss.close();
    wss.close();
  });

  return { app, server, wss, audioWss, room };
}

const port = Number(process.env.PORT || 3000);
const host = process.env.HOST || '0.0.0.0';
const { server } = createServerApp();

server.listen(port, host, () => {
  const lanUrls = getLanUrls(port);
  console.log('==================================================');
  console.log('  Cinema Dos Primos - Host Server (Porta 3000)');
  console.log('==================================================');
});

module.exports = { createServerApp, getLanUrls, SINGLE_ROOM_ID, SINGLE_ROOM_NAME };
