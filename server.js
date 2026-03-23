const http = require('http');
const WebSocket = require('ws');
const path = require('path');

// Protocol — inline for cloud deploy (no external shared/ dependency)
const MessageType = {
  REGISTER: 'register', REGISTERED: 'registered',
  CONNECT_REQUEST: 'connect-request', CONNECTION_INCOMING: 'connection-incoming',
  CONNECTION_ACCEPTED: 'connection-accepted', CONNECTION_DECLINED: 'connection-declined',
  CONNECTION_FAILED: 'connection-failed', DISCONNECT: 'disconnect', PEER_DISCONNECTED: 'peer-disconnected',
  UNATTENDED_CONNECT: 'unattended-connect', UNATTENDED_RESULT: 'unattended-result',
  OFFER: 'offer', ANSWER: 'answer', ICE_CANDIDATE: 'ice-candidate',
  CHAT_MESSAGE: 'chat-message', SCREEN_INFO: 'screen-info',
  MONITOR_LIST: 'monitor-list', SWITCH_MONITOR: 'switch-monitor', MONITOR_SWITCHED: 'monitor-switched',
  CTRL_ALT_DEL: 'ctrl-alt-del', LOCK_SCREEN: 'lock-screen', RESTART_REMOTE: 'restart-remote',
  SYSTEM_INFO_REQUEST: 'system-info-request', SYSTEM_INFO: 'system-info',
  HEARTBEAT: 'heartbeat', HEARTBEAT_ACK: 'heartbeat-ack', ERROR: 'error',
};
function createMessage(type, data = {}) { return JSON.stringify({ type, ...data, timestamp: Date.now() }); }
function parseMessage(raw) { try { return JSON.parse(raw); } catch { return null; } }

const PORT = process.env.PORT || 3000;
const HOST = process.env.HOST || '0.0.0.0';

// HTTP server for health checks (Render/Railway use this to verify the service is alive)
const server = http.createServer((req, res) => {
  if (req.url === '/' || req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*' });
    res.end(JSON.stringify({ status: 'ok', service: 'UITS Remote Support Signaling', clients: clients.size, uptime: process.uptime() }));
    return;
  }
  res.writeHead(404);
  res.end();
});

const wss = new WebSocket.Server({ server });

// Client registry: ID -> { ws, type, connectedTo, unattendedPassword }
const clients = new Map();
// Active sessions
const sessions = new Map();
// Rate limiter: IP -> { count, resetTime }
const rateLimiter = new Map();

function generateUniqueId() {
  let id;
  do {
    id = Math.floor(100000000 + Math.random() * 900000000).toString();
  } while (clients.has(id));
  return id;
}

function checkRateLimit(ip, limit = 20, windowMs = 60000) {
  const now = Date.now();
  const entry = rateLimiter.get(ip);
  if (!entry || now > entry.resetTime) {
    rateLimiter.set(ip, { count: 1, resetTime: now + windowMs });
    return true;
  }
  if (entry.count >= limit) return false;
  entry.count++;
  return true;
}

// Clean up stale rate limiter entries periodically
setInterval(() => {
  const now = Date.now();
  for (const [ip, entry] of rateLimiter) {
    if (now > entry.resetTime) rateLimiter.delete(ip);
  }
}, 60000);

function getClientIp(ws, req) {
  return req.headers['x-forwarded-for']?.split(',')[0]?.trim() || req.socket.remoteAddress;
}

wss.on('connection', (ws, req) => {
  let clientId = null;
  const ip = getClientIp(ws, req);
  ws.isAlive = true;

  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', (raw) => {
    const msg = parseMessage(raw.toString());
    if (!msg || !msg.type) return;

    // Rate limit all messages except heartbeats
    if (msg.type !== MessageType.HEARTBEAT) {
      if (!checkRateLimit(ip)) {
        ws.send(createMessage(MessageType.ERROR, { reason: 'Rate limit exceeded. Try again later.' }));
        return;
      }
    }

    switch (msg.type) {
      case MessageType.REGISTER: {
        // If already registered, unregister first
        if (clientId && clients.has(clientId)) {
          clients.delete(clientId);
        }
        clientId = generateUniqueId();
        clients.set(clientId, {
          ws,
          type: msg.clientType || 'unknown',
          connectedTo: null,
          unattendedPassword: msg.unattendedPassword || null
        });
        ws.send(createMessage(MessageType.REGISTERED, { id: clientId }));
        console.log(`[+] ${msg.clientType || 'unknown'} registered: ${clientId} (${ip})`);
        break;
      }

      case MessageType.CONNECT_REQUEST: {
        const targetId = String(msg.targetId || '').trim();
        if (!targetId || targetId === clientId) {
          ws.send(createMessage(MessageType.CONNECTION_FAILED, { reason: 'Invalid target ID' }));
          return;
        }
        const target = clients.get(targetId);
        if (!target || target.ws.readyState !== WebSocket.OPEN) {
          ws.send(createMessage(MessageType.CONNECTION_FAILED, { reason: 'Client not found or offline' }));
          return;
        }
        if (target.connectedTo) {
          ws.send(createMessage(MessageType.CONNECTION_FAILED, { reason: 'Client is already in a session' }));
          return;
        }
        // Forward connection request to target client
        target.ws.send(createMessage(MessageType.CONNECTION_INCOMING, {
          fromId: clientId,
          fromInfo: { type: 'primary' }
        }));
        console.log(`[~] Connection request: ${clientId} -> ${targetId}`);
        break;
      }

      case MessageType.CONNECTION_ACCEPTED: {
        const requesterId = msg.targetId;
        const requester = clients.get(requesterId);
        if (!requester || requester.ws.readyState !== WebSocket.OPEN) return;

        const sessionId = `${requesterId}-${clientId}-${Date.now()}`;
        sessions.set(sessionId, { primaryId: requesterId, clientId: clientId });

        // Mark both as connected
        const clientEntry = clients.get(clientId);
        if (clientEntry) clientEntry.connectedTo = requesterId;
        requester.connectedTo = clientId;

        requester.ws.send(createMessage(MessageType.CONNECTION_ACCEPTED, {
          fromId: clientId,
          sessionId
        }));
        console.log(`[✓] Connection accepted: ${requesterId} <-> ${clientId} (session: ${sessionId})`);
        break;
      }

      case MessageType.CONNECTION_DECLINED: {
        const requesterId = msg.targetId;
        const requester = clients.get(requesterId);
        if (requester && requester.ws.readyState === WebSocket.OPEN) {
          requester.ws.send(createMessage(MessageType.CONNECTION_DECLINED, { fromId: clientId }));
        }
        console.log(`[✗] Connection declined: ${clientId} declined ${requesterId}`);
        break;
      }

      // WebRTC signaling relay
      case MessageType.OFFER:
      case MessageType.ANSWER:
      case MessageType.ICE_CANDIDATE: {
        const targetId = msg.targetId;
        const target = clients.get(targetId);
        if (target && target.ws.readyState === WebSocket.OPEN) {
          const relay = { ...msg, fromId: clientId };
          delete relay.targetId;
          target.ws.send(createMessage(msg.type, relay));
        }
        break;
      }

      case MessageType.SCREEN_INFO: {
        const targetId = msg.targetId;
        const target = clients.get(targetId);
        if (target && target.ws.readyState === WebSocket.OPEN) {
          target.ws.send(createMessage(MessageType.SCREEN_INFO, {
            fromId: clientId,
            width: msg.width,
            height: msg.height
          }));
        }
        break;
      }

      case MessageType.CHAT_MESSAGE: {
        const targetId = msg.targetId;
        if (!targetId || typeof msg.message !== 'string') return;
        // Limit message length
        const safeMessage = msg.message.substring(0, 5000);
        const target = clients.get(targetId);
        if (target && target.ws.readyState === WebSocket.OPEN) {
          target.ws.send(createMessage(MessageType.CHAT_MESSAGE, {
            fromId: clientId,
            message: safeMessage
          }));
        }
        break;
      }

      case MessageType.DISCONNECT: {
        handleSessionEnd(clientId, msg.targetId);
        break;
      }

      // Unattended access
      case MessageType.UNATTENDED_CONNECT: {
        const targetId = String(msg.targetId || '').trim();
        if (!targetId || targetId === clientId) {
          ws.send(createMessage(MessageType.UNATTENDED_RESULT, { success: false, reason: 'Invalid target ID' }));
          return;
        }
        const target = clients.get(targetId);
        if (!target || target.ws.readyState !== WebSocket.OPEN) {
          ws.send(createMessage(MessageType.UNATTENDED_RESULT, { success: false, reason: 'Client not found or offline' }));
          return;
        }
        if (target.connectedTo) {
          ws.send(createMessage(MessageType.UNATTENDED_RESULT, { success: false, reason: 'Client is already in a session' }));
          return;
        }
        if (!target.unattendedPassword) {
          ws.send(createMessage(MessageType.UNATTENDED_RESULT, { success: false, reason: 'Unattended access not enabled on this client' }));
          return;
        }
        // Forward to target for password verification
        target.ws.send(createMessage(MessageType.UNATTENDED_CONNECT, {
          fromId: clientId,
          password: msg.password
        }));
        console.log(`[~] Unattended connect attempt: ${clientId} -> ${targetId}`);
        break;
      }

      case MessageType.UNATTENDED_RESULT: {
        const targetId = msg.targetId;
        const target = clients.get(targetId);
        if (target && target.ws.readyState === WebSocket.OPEN) {
          target.ws.send(createMessage(MessageType.UNATTENDED_RESULT, {
            success: msg.success,
            fromId: clientId,
            reason: msg.reason
          }));

          // If successful, set up session
          if (msg.success) {
            const sessionId = `${targetId}-${clientId}-${Date.now()}`;
            sessions.set(sessionId, { primaryId: targetId, clientId: clientId });
            const clientEntry = clients.get(clientId);
            if (clientEntry) clientEntry.connectedTo = targetId;
            target.connectedTo = clientId;
            console.log(`[✓] Unattended access granted: ${targetId} <-> ${clientId}`);
          }
        }
        break;
      }

      // Multi-monitor
      case MessageType.MONITOR_LIST:
      case MessageType.SWITCH_MONITOR:
      case MessageType.MONITOR_SWITCHED: {
        const targetId = msg.targetId;
        const target = clients.get(targetId);
        if (target && target.ws.readyState === WebSocket.OPEN) {
          const relay = { ...msg, fromId: clientId };
          delete relay.targetId;
          target.ws.send(createMessage(msg.type, relay));
        }
        break;
      }

      // System actions relay
      case MessageType.CTRL_ALT_DEL:
      case MessageType.LOCK_SCREEN:
      case MessageType.RESTART_REMOTE:
      case MessageType.SYSTEM_INFO_REQUEST:
      case MessageType.SYSTEM_INFO: {
        const targetId = msg.targetId;
        const target = clients.get(targetId);
        if (target && target.ws.readyState === WebSocket.OPEN) {
          const relay = { ...msg, fromId: clientId };
          delete relay.targetId;
          target.ws.send(createMessage(msg.type, relay));
        }
        break;
      }

      case MessageType.HEARTBEAT: {
        ws.send(createMessage(MessageType.HEARTBEAT_ACK));
        break;
      }
    }
  });

  ws.on('close', () => {
    handleClientDisconnect(clientId);
  });

  ws.on('error', (err) => {
    console.error(`[!] WebSocket error for ${clientId}: ${err.message}`);
  });
});

function handleSessionEnd(disconnectingId, peerId) {
  if (!disconnectingId) return;

  // Notify peer
  if (peerId) {
    const peer = clients.get(peerId);
    if (peer && peer.ws.readyState === WebSocket.OPEN) {
      peer.ws.send(createMessage(MessageType.PEER_DISCONNECTED, { fromId: disconnectingId }));
      peer.connectedTo = null;
    }
  }

  // Clear connection state
  const client = clients.get(disconnectingId);
  if (client) client.connectedTo = null;

  // Remove sessions
  for (const [sessionId, session] of sessions) {
    if (session.primaryId === disconnectingId || session.clientId === disconnectingId) {
      sessions.delete(sessionId);
    }
  }
}

function handleClientDisconnect(clientId) {
  if (!clientId) return;

  const client = clients.get(clientId);
  if (client && client.connectedTo) {
    handleSessionEnd(clientId, client.connectedTo);
  }

  clients.delete(clientId);
  console.log(`[-] Client disconnected: ${clientId}`);
}

// Heartbeat to detect dead connections
const heartbeatInterval = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) {
      ws.terminate();
      return;
    }
    ws.isAlive = false;
    ws.ping();
  });
}, 30000);

wss.on('close', () => {
  clearInterval(heartbeatInterval);
});

const listenPort = PORT;

server.listen(listenPort, HOST, () => {
  console.log(`
╔══════════════════════════════════════════════╗
║   UITS Remote Support - Signaling Server     ║
║   Running on ${HOST}:${String(listenPort).padEnd(27)}║
║   Ready for remote connections               ║
╚══════════════════════════════════════════════╝
  `);
});
