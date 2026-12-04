const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const path = require('path');
const { spawn } = require('child_process');
const crypto = require('crypto');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

app.use(express.static(path.join(__dirname, 'public')));

// Estado da Sala
const room = {
  id: 'sala-principal',
  name: 'Cinema dos Primos',
  hostId: null,
  hostName: null,
  hostSocket: null,
  isSharing: false,
  viewers: new Map(), // key: viewerId, value: { id, name, joinedAt, socket }
  accessHistory: [],
};

// Processo de áudio isolado nativo
let audioCaptureProcess = null;

function stopWindowKeepAlive() {
  if (audioCaptureProcess) {
    try {
      audioCaptureProcess.kill();
    } catch (e) {
      console.error('Erro ao encerrar AppAudioCapture:', e);
    }
    audioCaptureProcess = null;
  }
}

function sendJson(ws, data) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(data));
  }
}

function sanitizeDisplayName(name, fallback) {
  if (!name || typeof name !== 'string') return fallback;
  const trimmed = name.trim();
  return trimmed.length > 0 ? trimmed.slice(0, 30) : fallback;
}

function broadcastToViewers(data) {
  for (const viewer of room.viewers.values()) {
    sendJson(viewer.socket, data);
  }
}

function broadcastViewerCount() {
  const count = room.viewers.size;
  const countData = { type: 'viewer-count-update', viewerCount: count };
  sendJson(room.hostSocket, countData);
  broadcastToViewers(countData);
}

function pushAccessEvent(event) {
  const accessItem = {
    ...event,
    timestamp: Date.now(),
  };
  room.accessHistory.unshift(accessItem);
  if (room.accessHistory.length > 50) {
    room.accessHistory.pop();
  }
  sendJson(room.hostSocket, { type: 'access-history-update', accessHistory: room.accessHistory });
}

function detachClient(ws) {
  if (!ws.clientMeta) return;

  const { role, clientId, name } = ws.clientMeta;

  if (role === 'host') {
    if (room.hostSocket === ws) {
      room.hostSocket = null;
      room.hostId = null;
      room.isSharing = false;
      stopWindowKeepAlive();
      broadcastToViewers({
        type: 'stream-status',
        hostOnline: false,
        hostName: null,
        isSharing: false,
      });
    }
  } else if (role === 'viewer') {
    if (room.viewers.has(clientId)) {
      room.viewers.delete(clientId);
      pushAccessEvent({
        action: 'left',
        viewerId: clientId,
        viewerName: name,
      });
      sendJson(room.hostSocket, {
        type: 'viewer-left',
        viewerId: clientId,
        viewerName: name,
        viewerCount: room.viewers.size,
      });
      broadcastViewerCount();
    }
  }

  ws.clientMeta = null;
}

wss.on('connection', (ws) => {
  ws.isAlive = true;

  ws.on('pong', () => {
    ws.isAlive = true;
  });

  ws.on('message', (message) => {
    try {
      const msg = JSON.parse(message);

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

          // Expurgar conexões mortas ou inativas da lista de espectadores
          for (const [vId, viewer] of room.viewers.entries()) {
            if (!viewer.socket || viewer.socket.readyState !== WebSocket.OPEN) {
              room.viewers.delete(vId);
            }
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

          // Expurgar qualquer espectador inativo da memória antes de adicionar o novo
          for (const [vId, viewer] of room.viewers.entries()) {
            if (!viewer.socket || viewer.socket.readyState !== WebSocket.OPEN) {
              room.viewers.delete(vId);
            }
          }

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

        case 'start-share': {
          if (ws.clientMeta?.role === 'host') {
            room.isSharing = true;
            broadcastToViewers({
              type: 'stream-status',
              hostOnline: true,
              hostName: room.hostName,
              isSharing: true,
            });
          }
          break;
        }

        case 'stop-share': {
          if (ws.clientMeta?.role === 'host') {
            room.isSharing = false;
            stopWindowKeepAlive();
            broadcastToViewers({
              type: 'stream-status',
              hostOnline: true,
              hostName: room.hostName,
              isSharing: false,
            });
          }
          break;
        }

        case 'offer': {
          if (ws.clientMeta?.role === 'host') {
            const targetViewer = room.viewers.get(msg.targetViewerId);
            if (targetViewer) {
              sendJson(targetViewer.socket, {
                type: 'offer',
                sdp: msg.sdp,
                hostId: room.hostId,
              });
            }
          }
          break;
        }

        case 'answer': {
          if (ws.clientMeta?.role === 'viewer') {
            sendJson(room.hostSocket, {
              type: 'answer',
              sdp: msg.sdp,
              viewerId: ws.clientMeta.clientId,
            });
          }
          break;
        }

        case 'ice-candidate': {
          if (ws.clientMeta?.role === 'host') {
            const targetViewer = room.viewers.get(msg.targetViewerId);
            if (targetViewer) {
              sendJson(targetViewer.socket, {
                type: 'ice-candidate',
                candidate: msg.candidate,
              });
            }
          } else if (ws.clientMeta?.role === 'viewer') {
            sendJson(room.hostSocket, {
              type: 'ice-candidate',
              candidate: msg.candidate,
              viewerId: ws.clientMeta.clientId,
            });
          }
          break;
        }

        case 'keep-alive-app': {
          if (ws.clientMeta?.role === 'host' && msg.processName) {
            stopWindowKeepAlive();
            const exePath = path.join(__dirname, 'bin', 'AppAudioCapture.exe');
            audioCaptureProcess = spawn(exePath, ['--keep-alive', msg.processName]);
          }
          break;
        }

        default:
          break;
      }
    } catch (err) {
      console.error('Erro ao processar mensagem do WebSocket:', err);
    }
  });

  ws.on('close', () => {
    detachClient(ws);
  });

  ws.on('error', () => {
    detachClient(ws);
  });
});

// Limpeza automática de conexões fantasma/zumbis a cada 10 segundos
const heartbeatInterval = setInterval(() => {
  for (const client of wss.clients) {
    if (client.readyState !== WebSocket.OPEN || !client.isAlive) {
      detachClient(client);
      client.terminate();
      continue;
    }
    client.isAlive = false;
    client.ping();
  }
}, 10000);

wss.on('close', () => {
  clearInterval(heartbeatInterval);
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`Servidor rodando na porta ${PORT}`);
});
