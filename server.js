/**
 * RemoteDisplay WebSocket Relay Server
 * 
 * Enables AnyDesk-style connections over the internet.
 * Mac (host) registers with a 9-digit code.
 * iOS (client) connects using that code.
 * All messages (control text + H.264 video binary) are forwarded between them.
 */

const { WebSocketServer } = require('ws');
const http = require('http');

const PORT = process.env.PORT || 8080;

// Active sessions: code -> { host: WebSocket, client: WebSocket }
const sessions = new Map();

// Map each WebSocket to its role info: { role, code }
const wsInfo = new WeakMap();

// Create HTTP server for health checks
const httpServer = http.createServer((req, res) => {
  if (req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({
      status: 'ok',
      activeSessions: sessions.size,
      uptime: process.uptime()
    }));
    return;
  }
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('RemoteDisplay Relay Server');
});

const wss = new WebSocketServer({ server: httpServer });

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', (data, isBinary) => {
    const info = wsInfo.get(ws);

    // --- Already registered/connected: forward to peer ---
    if (info) {
      const session = sessions.get(info.code);
      if (!session) return;

      // Ensure only the active host or client of the session can send messages
      if (info.role === 'host' && session.host !== ws) return;
      if (info.role === 'client' && session.client !== ws) return;

      // Determine peer
      const peer = info.role === 'host' ? session.client : session.host;
      if (peer && peer.readyState === 1) {
        peer.send(data, { binary: isBinary });
      }
      return;
    }

    // --- Not registered yet: expect a text command ---
    if (isBinary) {
      ws.send(JSON.stringify({ error: 'Expected text command first' }));
      return;
    }

    const message = data.toString().trim();

    // HOST registers: REGISTER:<code>
    if (message.startsWith('REGISTER:')) {
      const code = message.substring('REGISTER:'.length).trim();
      if (!code || code.length < 6) {
        ws.send(JSON.stringify({ error: 'Invalid code' }));
        return;
      }

      // Clean up old session for this code
      if (sessions.has(code)) {
        const old = sessions.get(code);
        if (old.host && old.host !== ws && old.host.readyState === 1) {
          old.host.send(JSON.stringify({ event: 'replaced' }));
          old.host.close();
        }
        if (old.client && old.client.readyState === 1) {
          old.client.send(JSON.stringify({ event: 'host_disconnected' }));
          old.client.close();
        }
      }

      wsInfo.set(ws, { role: 'host', code });
      sessions.set(code, { host: ws, client: null });

      ws.send(JSON.stringify({ event: 'registered', code }));
      console.log(`[HOST] Registered code=${code} (${sessions.size} sessions)`);
    }

    // CLIENT connects: CONNECT:<code>
    else if (message.startsWith('CONNECT:')) {
      const code = message.substring('CONNECT:'.length).trim();

      if (!sessions.has(code)) {
        ws.send(JSON.stringify({ error: 'no_host', message: 'No host found for this code' }));
        console.log(`[CLIENT] No host for code=${code}`);
        return;
      }

      const session = sessions.get(code);
      if (!session.host || session.host.readyState !== 1) {
        ws.send(JSON.stringify({ error: 'host_offline', message: 'Host is offline' }));
        sessions.delete(code);
        return;
      }

      // Disconnect existing client if any
      if (session.client && session.client.readyState === 1) {
        session.client.send(JSON.stringify({ event: 'replaced' }));
        session.client.close();
      }

      wsInfo.set(ws, { role: 'client', code });
      session.client = ws;

      // Notify both sides
      ws.send(JSON.stringify({ event: 'connected', code }));
      session.host.send(JSON.stringify({ event: 'client_connected' }));

      console.log(`[CLIENT] Connected to code=${code}`);
    }

    else {
      ws.send(JSON.stringify({ error: 'Unknown command' }));
    }
  });

  ws.on('close', () => {
    const info = wsInfo.get(ws);
    if (!info) return;

    const session = sessions.get(info.code);
    if (!session) return;

    if (info.role === 'host') {
      if (session.host === ws) {
        if (session.client && session.client.readyState === 1) {
          session.client.send(JSON.stringify({ event: 'host_disconnected' }));
          session.client.close();
        }
        sessions.delete(info.code);
        console.log(`[HOST] Disconnected code=${info.code} (${sessions.size} sessions)`);
      } else {
        console.log(`[HOST] Stale host socket closed for code=${info.code}`);
      }
    } else {
      if (session.client === ws) {
        if (session.host && session.host.readyState === 1) {
          session.host.send(JSON.stringify({ event: 'client_disconnected' }));
        }
        session.client = null;
        console.log(`[CLIENT] Disconnected from code=${info.code}`);
      } else {
        console.log(`[CLIENT] Stale client socket closed for code=${info.code}`);
      }
    }
  });

  ws.on('error', (err) => {
    console.error(`[WS] Error: ${err.message}`);
  });
});

// Ping interval to detect dead connections
const pingInterval = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (!ws.isAlive) { ws.terminate(); return; }
    ws.isAlive = false;
    ws.ping();
  });
}, 30000);

wss.on('close', () => clearInterval(pingInterval));

httpServer.listen(PORT, () => {
  console.log(`🚀 RemoteDisplay Relay Server on port ${PORT}`);
  console.log(`   Health: http://localhost:${PORT}/health`);
});
