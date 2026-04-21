'use strict';

const express = require('express');
const { createRaftNode } = require('./raft');

const PORT = parseInt(process.env.PORT || '5001', 10);
const NODE_ID = process.env.NODE_ID || 'replica1';
const PEERS_ENV = process.env.PEERS || '';

// peers: "replica2=http://replica2:5002,replica3=http://replica3:5003"
const peers = PEERS_ENV
  ? PEERS_ENV.split(',').map(p => {
      const [id, url] = p.split('=');
      return { id, url };
    })
  : [];

const app = express();
app.use(express.json());

// Committed strokes in-order (for new clients to sync)
const committedLog = [];

const raft = createRaftNode(NODE_ID, peers, (data, index) => {
  // called when an entry is committed
  committedLog[index] = data;
});

// ─── RAFT ENDPOINTS ───────────────────────────────────────────────────────────

app.post('/request-vote', (req, res) => {
  res.json(raft.handleRequestVote(req.body));
});

app.post('/append-entries', (req, res) => {
  res.json(raft.handleAppendEntries(req.body));
});

app.post('/heartbeat', (req, res) => {
  res.json(raft.handleHeartbeat(req.body));
});

app.get('/sync-log', (req, res) => {
  res.json(raft.handleSyncLog(req.query));
});

app.post('/sync-log', (req, res) => {
  res.json(raft.handleSyncLog(req.body));
});

app.get('/status', (req, res) => {
  res.json(raft.getStatus());
});

// ─── CLIENT ENTRY (gateway → leader) ─────────────────────────────────────────

app.post('/append', async (req, res) => {
  const { data } = req.body;
  const result = await raft.appendEntry(data);
  res.json(result);
});

// ─── HEALTH ───────────────────────────────────────────────────────────────────

app.get('/health', (req, res) => res.json({ ok: true }));

// ─── START ────────────────────────────────────────────────────────────────────

app.listen(PORT, () => {
  console.log(`[${NODE_ID}] Listening on port ${PORT}`);
  console.log(`[${NODE_ID}] Peers: ${peers.map(p => p.id + '@' + p.url).join(', ')}`);
});
