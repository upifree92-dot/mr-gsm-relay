const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = parseInt(process.env.PORT || '8765', 10);
const HOST = process.env.HOST || '0.0.0.0';

// token -> { customer: ws, technician: ws | null, phoneInfo: object | null, createdAt: number }
const sessions = new Map();

function safeSendJson(ws, obj) {
  if (ws && ws.readyState === 1) {
    ws.send(JSON.stringify(obj));
  }
}

function startRelayServer({ port = PORT, host = HOST, log = console.log } = {}) {
  return new Promise((resolve, reject) => {
const server = http.createServer((req, res) => {
  if (req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(
      JSON.stringify({
        ok: true,
        service: 'mr-gsm-tool-relay',
        activeCustomers: sessions.size,
        pairedSessions: Array.from(sessions.values()).filter((s) => s.technician).length,
        uptimeSec: Math.floor(process.uptime()),
      })
    );
    return;
  }
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('MR GSM TOOL Remote ADB Relay Server is running.\nConnect via WebSocket (ws:// or wss://).\n');
});

const wss = new WebSocketServer({ server });

wss.on('connection', (ws, req) => {
  ws.isAlive = true;
  ws.role = null;
  ws.token = null;

  const clientIp = req.headers['x-forwarded-for'] || req.socket.remoteAddress || 'unknown';
  console.log(`[relay] new connection from ${clientIp}`);

  ws.on('error', () => {
    // Ignore abrupt socket errors; close handler will clean up session
  });

  ws.on('pong', () => {
    ws.isAlive = true;
  });

  ws.on('message', (data, isBinary) => {
    // Binary frames are multiplexed TCP tunnel data -> forward directly to peer
    if (isBinary) {
      if (!ws.token) return;
      const session = sessions.get(ws.token);
      if (!session) return;
      const peer = ws.role === 'customer' ? session.technician : session.customer;
      if (peer && peer.readyState === 1) {
        peer.send(data, { binary: true });
      }
      return;
    }

    // Text frames are JSON control messages
    let msg;
    try {
      msg = JSON.parse(data.toString('utf8'));
    } catch {
      return;
    }

    if (msg.type === 'register_customer') {
      const token = String(msg.token || '').trim().toLowerCase();
      if (!token || token.length < 6) {
        safeSendJson(ws, { type: 'error', message: 'Invalid customer token.' });
        return;
      }

      // Close previous customer socket for the same token if reconnecting
      const existing = sessions.get(token);
      if (existing && existing.customer && existing.customer !== ws) {
        try {
          existing.customer.close(4000, 'Replaced by new customer session');
        } catch {}
      }

      ws.role = 'customer';
      ws.token = token;

      const session = {
        customer: ws,
        technician: existing ? existing.technician : null,
        phoneInfo: msg.phoneInfo || null,
        createdAt: Date.now(),
      };
      sessions.set(token, session);

      console.log(`[relay] customer registered token=${token.slice(0, 6)}..${token.slice(-4)}`);
      safeSendJson(ws, { type: 'registered', token });

      if (session.technician && session.technician.readyState === 1) {
        safeSendJson(session.technician, { type: 'customer_reconnected', phoneInfo: session.phoneInfo });
        safeSendJson(ws, { type: 'technician_paired' });
      }
      return;
    }

    if (msg.type === 'connect_technician') {
      const token = String(msg.token || '').trim().toLowerCase();
      if (!token) {
        safeSendJson(ws, { type: 'error', message: 'Please enter a customer token.' });
        return;
      }

      const session = sessions.get(token);
      if (!session || !session.customer || session.customer.readyState !== 1) {
        safeSendJson(ws, {
          type: 'error',
          message: 'Customer not online for this token. Ask customer to press Start.',
        });
        return;
      }

      // Replace existing technician if any
      if (session.technician && session.technician !== ws && session.technician.readyState === 1) {
        safeSendJson(session.technician, { type: 'error', message: 'Another technician took over this session.' });
        try {
          session.technician.close(4001, 'Replaced');
        } catch {}
      }

      ws.role = 'technician';
      ws.token = token;
      session.technician = ws;

      console.log(`[relay] technician paired token=${token.slice(0, 6)}..${token.slice(-4)}`);
      safeSendJson(ws, {
        type: 'paired',
        token,
        phoneInfo: session.phoneInfo,
      });
      safeSendJson(session.customer, { type: 'technician_paired' });
      return;
    }

    if (msg.type === 'phone_status' && ws.role === 'customer' && ws.token) {
      const session = sessions.get(ws.token);
      if (session) {
        session.phoneInfo = msg.phoneInfo || null;
        if (session.technician && session.technician.readyState === 1) {
          safeSendJson(session.technician, { type: 'phone_status', phoneInfo: session.phoneInfo });
        }
      }
      return;
    }

    if (msg.type === 'remote_cmd' && ws.role === 'technician' && ws.token) {
      const session = sessions.get(ws.token);
      if (session && session.customer && session.customer.readyState === 1) {
        safeSendJson(session.customer, msg);
      }
      return;
    }

    if (msg.type === 'remote_cmd_result' && ws.role === 'customer' && ws.token) {
      const session = sessions.get(ws.token);
      if (session && session.technician && session.technician.readyState === 1) {
        safeSendJson(session.technician, msg);
      }
      return;
    }

    if (msg.type === 'ping') {
      safeSendJson(ws, { type: 'pong', ts: Date.now() });
    }
  });

  ws.on('close', () => {
    if (!ws.token) return;
    const session = sessions.get(ws.token);
    if (!session) return;

    if (ws.role === 'customer' && session.customer === ws) {
      console.log(`[relay] customer disconnected token=${ws.token.slice(0, 6)}..${ws.token.slice(-4)}`);
      if (session.technician && session.technician.readyState === 1) {
        safeSendJson(session.technician, { type: 'customer_disconnected' });
      }
      sessions.delete(ws.token);
    } else if (ws.role === 'technician' && session.technician === ws) {
      console.log(`[relay] technician disconnected token=${ws.token.slice(0, 6)}..${ws.token.slice(-4)}`);
      session.technician = null;
      if (session.customer && session.customer.readyState === 1) {
        safeSendJson(session.customer, { type: 'technician_disconnected' });
      }
    }
  });
});

// Keepalive heartbeat
const interval = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (!ws.isAlive) return ws.terminate();
    ws.isAlive = false;
    ws.ping();
  });
}, 25000);

wss.on('close', () => clearInterval(interval));

server.on('error', (err) => {
  wss.close();
  reject(err);
});

server.listen(port, host, () => {
  log(`[relay] MR GSM TOOL Relay Server listening on ws://${host}:${port}`);
  resolve({ server, wss, port, sessions });
});
  });
}

module.exports = { startRelayServer };

if (require.main === module) {
  startRelayServer().catch((err) => {
    console.error(`[relay] failed to start: ${err.message}`);
    process.exit(1);
  });
}
