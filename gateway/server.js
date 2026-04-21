'use strict';

const http = require('http');
const https = require('https');
const express = require('express');
const { WebSocketServer } = require('ws');

const PORT = parseInt(process.env.PORT || '4000', 10);

// Replica list from env
const REPLICAS = (process.env.REPLICAS || 'replica1=http://replica1:5001,replica2=http://replica2:5002,replica3=http://replica3:5003')
  .split(',')
  .map(r => {
    const [id, url] = r.split('=');
    return { id, url };
  });

// ─── STATE ────────────────────────────────────────────────────────────────────

let currentLeaderUrl = null;
let leaderCheckInterval;

// ─── HELPERS ─────────────────────────────────────────────────────────────────

function getJSON(url) {
  return new Promise((resolve, reject) => {
    const lib = url.startsWith('https') ? https : http;
    const req = lib.get(url, { timeout: 600 }, (res) => {
      let raw = '';
      res.on('data', d => raw += d);
      res.on('end', () => {
        try { resolve(JSON.parse(raw)); } catch { resolve(null); }
      });
    });
    req.on('error', reject);
    req.on('timeout', () => { req.destroy(); reject(new Error('timeout')); });
  });
}

function postJSON(url, body) {
  return new Promise((resolve, reject) => {
    const data = JSON.stringify(body);
    const parsed = new URL(url);
    const lib = url.startsWith('https') ? https : http;
    const options = {
      hostname: parsed.hostname,
      port: parsed.port,
      path: parsed.pathname,
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'Content-Length': Buffer.byteLength(data),
      },
      timeout: 800,
    };
    const req = lib.request(options, (res) => {
      let raw = '';
      res.on('data', chunk => raw += chunk);
      res.on('end', () => {
        try { resolve(JSON.parse(raw)); } catch { resolve(null); }
      });
    });
    req.on('error', reject);
    req.on('timeout', () => { req.destroy(); reject(new Error('timeout')); });
    req.write(data);
    req.end();
  });
}

function log(...args) {
  console.log(new Date().toISOString(), '[gateway]', ...args);
}

// ─── LEADER DISCOVERY ────────────────────────────────────────────────────────

async function discoverLeader() {
  for (const replica of REPLICAS) {
    try {
      const status = await getJSON(replica.url + '/status');
      if (status && status.role === 'leader') {
        if (currentLeaderUrl !== replica.url) {
          log(`Leader discovered: ${replica.id} @ ${replica.url}`);
          currentLeaderUrl = replica.url;
        }
        return replica.url;
      }
    } catch (e) {
      // node unreachable, try next
    }
  }
  currentLeaderUrl = null;
  return null;
}

async function getLeaderUrl() {
  if (currentLeaderUrl) {
    // Validate it's still leader
    try {
      const status = await getJSON(currentLeaderUrl + '/status');
      if (status && status.role === 'leader') return currentLeaderUrl;
    } catch { /* fall through */ }
    currentLeaderUrl = null;
  }
  return discoverLeader();
}

// Background leader polling
leaderCheckInterval = setInterval(discoverLeader, 1000);
discoverLeader(); // immediate

// ─── EXPRESS (health / debug) ─────────────────────────────────────────────────

const app = express();
app.use(express.json());

// Allow browser clients (frontend on :3000) to call gateway HTTP endpoints.
app.use((req, res, next) => {
  res.header('Access-Control-Allow-Origin', process.env.CORS_ORIGIN || 'http://localhost:3000');
  res.header('Access-Control-Allow-Methods', 'GET,POST,PUT,PATCH,DELETE,OPTIONS');
  res.header('Access-Control-Allow-Headers', 'Content-Type, Authorization');

  if (req.method === 'OPTIONS') {
    res.sendStatus(204);
    return;
  }

  next();
});

app.get('/health', (req, res) => res.json({ ok: true }));
app.get('/leader', (req, res) => res.json({ leader: currentLeaderUrl }));

app.get('/cluster-status', async (req, res) => {
  const results = await Promise.all(
    REPLICAS.map(async r => {
      try {
        const s = await getJSON(r.url + '/status');
        return { ...r, ...s, online: true };
      } catch {
        return { ...r, online: false };
      }
    })
  );
  res.json(results);
});

// ─── HTTP SERVER ─────────────────────────────────────────────────────────────

const server = http.createServer(app);

// ─── WEBSOCKET SERVER ─────────────────────────────────────────────────────────

const wss = new WebSocketServer({ server });
const clients = new Set();

// Committed event history (from committed RAFT log)
const committedEvents = [];

wss.on('connection', (ws) => {
  clients.add(ws);
  log(`Client connected. Total: ${clients.size}`);

  // Send committed history to new client
  if (committedEvents.length > 0) {
    ws.send(JSON.stringify({ type: 'replay', events: committedEvents }));
  }

  ws.on('message', async (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }

    if (['draw', 'clear', 'undo', 'redo'].includes(msg.type)) {
      await handleClientEvent(msg);
    } else if (msg.type === 'stroke') {
      await handleClientEvent({ type: 'stroke', stroke: msg.stroke });
    } else if (msg.type === 'CLEAR') {
      await handleClientEvent({ type: 'clear' });
    }
  });

  ws.on('close', () => {
    clients.delete(ws);
    log(`Client disconnected. Total: ${clients.size}`);
  });

  ws.on('error', (e) => {
    log('WS error:', e.message);
    clients.delete(ws);
  });
});

async function handleClientEvent(event) {
  // Retry up to 5 times across possibly different leaders
  for (let attempt = 0; attempt < 5; attempt++) {
    const leaderUrl = await getLeaderUrl();
    if (!leaderUrl) {
      log('No leader available, waiting...');
      await sleep(300);
      continue;
    }

    try {
      const res = await postJSON(leaderUrl + '/append', { data: event });
      if (res && res.success) {
        // Committed - broadcast to all clients
        committedEvents.push(event);
        broadcast(event);
        return;
      } else if (res && res.error === 'not leader') {
        log(`Node thought leader changed, re-discovering...`);
        currentLeaderUrl = null;
      }
    } catch (e) {
      log(`Leader ${leaderUrl} unreachable: ${e.message}, re-discovering...`);
      currentLeaderUrl = null;
    }

    await sleep(200);
  }

  log(`Failed to commit event type=${event.type} after retries`);
}

function broadcast(msg) {
  const raw = JSON.stringify(msg);
  for (const client of clients) {
    if (client.readyState === 1 /* OPEN */) {
      client.send(raw);
    }
  }
}

function sleep(ms) {
  return new Promise(r => setTimeout(r, ms));
}

// ─── START ────────────────────────────────────────────────────────────────────

server.listen(PORT, () => {
  log(`Gateway listening on port ${PORT}`);
  log(`Replicas: ${REPLICAS.map(r => r.id + '@' + r.url).join(', ')}`);
});
