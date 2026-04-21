'use strict';

const http = require('http');

// ─── RAFT STATE ───────────────────────────────────────────────────────────────

function createRaftNode(selfId, peers, onCommit) {
  const state = {
    id: selfId,
    peers,               // array of { id, url }
    currentTerm: 0,
    votedFor: null,
    log: [],             // [{term, index, data}]
    commitIndex: -1,
    lastApplied: -1,
    role: 'follower',    // follower | candidate | leader
    leaderId: null,
    electionTimer: null,
    heartbeatTimer: null,
    nextIndex: {},       // leader only: peer id -> next log index to send
    matchIndex: {},      // leader only: peer id -> highest log index known replicated
    pendingAppends: new Map(), // leader only: log index -> [{ resolve, timer }]
    onCommit,
  };

  // ─── TIMERS ─────────────────────────────────────────────────────────────────

  function electionTimeout() {
    return Math.floor(Math.random() * 300) + 500; // 500–800 ms
  }

  function resetElectionTimer() {
    clearTimeout(state.electionTimer);
    state.electionTimer = setTimeout(startElection, electionTimeout());
  }

  function stopElectionTimer() {
    clearTimeout(state.electionTimer);
  }

  function startHeartbeatTimer() {
    clearInterval(state.heartbeatTimer);
    state.heartbeatTimer = setInterval(sendHeartbeats, 150);
  }

  function stopHeartbeatTimer() {
    clearInterval(state.heartbeatTimer);
  }

  // ─── ROLE TRANSITIONS ────────────────────────────────────────────────────────

  function becomeFollower(term, leaderId) {
    const prev = state.role;
    state.currentTerm = term;
    state.votedFor = null;
    state.role = 'follower';
    state.leaderId = leaderId;
    stopHeartbeatTimer();
    resetElectionTimer();
    if (prev !== 'follower') {
      log(`[${state.id}] → FOLLOWER  term=${term} leader=${leaderId}`);
    }
  }

  function becomeCandidate() {
    state.currentTerm += 1;
    state.votedFor = state.id;
    state.role = 'candidate';
    state.leaderId = null;
    stopHeartbeatTimer();
    resetElectionTimer();
    log(`[${state.id}] → CANDIDATE  term=${state.currentTerm}`);
  }

  function becomeLeader() {
    state.role = 'leader';
    state.leaderId = state.id;
    stopElectionTimer();
    // initialise leader volatile state
    for (const peer of state.peers) {
      state.nextIndex[peer.id] = state.log.length;
      state.matchIndex[peer.id] = -1;
    }
    log(`[${state.id}] → LEADER  term=${state.currentTerm}`);
    startHeartbeatTimer();
    // send immediate heartbeats
    sendHeartbeats();
  }

  // ─── ELECTION ────────────────────────────────────────────────────────────────

  async function startElection() {
    becomeCandidate();
    const term = state.currentTerm;
    let votes = 1; // vote for self

    const lastLogIndex = state.log.length - 1;
    const lastLogTerm = lastLogIndex >= 0 ? state.log[lastLogIndex].term : -1;

    const voteRequests = state.peers.map(peer =>
      postJSON(peer.url + '/request-vote', {
        term,
        candidateId: state.id,
        lastLogIndex,
        lastLogTerm,
      }).catch(() => null)
    );

    const results = await Promise.all(voteRequests);

    for (const res of results) {
      if (!res) continue;
      if (res.term > state.currentTerm) {
        becomeFollower(res.term, null);
        return;
      }
      if (res.voteGranted) votes++;
    }

    const majority = Math.floor((state.peers.length + 1) / 2) + 1;
    log(`[${state.id}] Election result: ${votes}/${state.peers.length + 1} votes (need ${majority})`);

    if (state.role === 'candidate' && votes >= majority) {
      becomeLeader();
    } else if (state.role === 'candidate') {
      becomeFollower(state.currentTerm, null);
    }
  }

  // ─── HEARTBEATS ──────────────────────────────────────────────────────────────

  async function sendHeartbeats() {
    if (state.role !== 'leader') return;

    for (const peer of state.peers) {
      sendAppendEntries(peer);
    }
  }

  async function sendAppendEntries(peer) {
    if (state.role !== 'leader') return;

    const nextIdx = state.nextIndex[peer.id] !== undefined ? state.nextIndex[peer.id] : state.log.length;
    const prevLogIndex = nextIdx - 1;
    const prevLogTerm = prevLogIndex >= 0 && state.log[prevLogIndex] ? state.log[prevLogIndex].term : -1;
    const entries = state.log.slice(nextIdx);

    try {
      const res = await postJSON(peer.url + '/append-entries', {
        term: state.currentTerm,
        leaderId: state.id,
        prevLogIndex,
        prevLogTerm,
        entries,
        leaderCommit: state.commitIndex,
      });

      if (!res) return;

      if (res.term > state.currentTerm) {
        becomeFollower(res.term, null);
        return;
      }

      if (res.success) {
        state.matchIndex[peer.id] = prevLogIndex + entries.length;
        state.nextIndex[peer.id] = state.matchIndex[peer.id] + 1;
        tryCommit();
      } else {
        // Follower requested catch-up via logLength
        if (typeof res.logLength === 'number') {
           const catchUpIndex = res.logLength;
           const missingEntries = state.log.slice(catchUpIndex);
           
           // Leader calls /sync-log on the follower with missing entries
           postJSON(peer.url + '/sync-log', {
               term: state.currentTerm,
               commitIndex: state.commitIndex,
               entries: missingEntries,
               fromIndex: catchUpIndex
           }).then(syncRes => {
               if (syncRes && syncRes.success) {
                   state.matchIndex[peer.id] = catchUpIndex + missingEntries.length - 1;
                   state.nextIndex[peer.id] = state.matchIndex[peer.id] + 1;
                   tryCommit();
               }
           }).catch(() => {});
        } else {
           // Standard fallback decrement
           state.nextIndex[peer.id] = Math.max(0, nextIdx - 1);
        }
      }
    } catch (e) {
      // peer unreachable, skip
    }
  }

  // ─── COMMIT ──────────────────────────────────────────────────────────────────

  function tryCommit() {
    const n = state.log.length;
    for (let idx = n - 1; idx > state.commitIndex; idx--) {
      if (state.log[idx].term !== state.currentTerm) continue;

      let count = 1; // self
      for (const peer of state.peers) {
        if (state.matchIndex[peer.id] >= idx) count++;
      }
      const majority = Math.floor((state.peers.length + 1) / 2) + 1;
      if (count >= majority) {
        advanceCommitIndex(idx);
        break;
      }
    }
  }

  function advanceCommitIndex(newCommitIndex) {
    for (let i = state.commitIndex + 1; i <= newCommitIndex; i++) {
      state.commitIndex = i;
      state.lastApplied = i;
      const committedEntry = state.log[i];
      const committedType = getEntryType(committedEntry.data);
      log(`[${state.id}] COMMIT index=${i} term=${committedEntry.term} type=${committedType}`);
      if (typeof onCommit === 'function') onCommit(state.log[i].data, i);
      resolvePendingAppend(i, { success: true, index: i, committed: true });
    }
  }

  function resolvePendingAppend(index, payload) {
    const waiters = state.pendingAppends.get(index);
    if (!waiters) return;

    for (const waiter of waiters) {
      clearTimeout(waiter.timer);
      waiter.resolve(payload);
    }
    state.pendingAppends.delete(index);
  }

  // ─── PUBLIC API HANDLERS ─────────────────────────────────────────────────────

  function handleRequestVote({ term, candidateId, lastLogIndex, lastLogTerm }) {
    if (term > state.currentTerm) {
      becomeFollower(term, null);
    }

    const myLastIndex = state.log.length - 1;
    const myLastTerm = myLastIndex >= 0 ? state.log[myLastIndex].term : -1;
    const logOk = lastLogTerm > myLastTerm ||
      (lastLogTerm === myLastTerm && lastLogIndex >= myLastIndex);

    const grant = term >= state.currentTerm &&
      (state.votedFor === null || state.votedFor === candidateId) &&
      logOk;

    if (grant) {
      state.votedFor = candidateId;
      resetElectionTimer();
      log(`[${state.id}] Voted for ${candidateId} term=${term}`);
    }

    return { term: state.currentTerm, voteGranted: grant };
  }

  function handleAppendEntries({ term, leaderId, prevLogIndex, prevLogTerm, entries, leaderCommit }) {
    if (term < state.currentTerm) {
      return { term: state.currentTerm, success: false };
    }

    becomeFollower(term, leaderId);

    // log consistency check
    if (prevLogIndex >= 0) {
      if (state.log.length <= prevLogIndex || !state.log[prevLogIndex] ||
          state.log[prevLogIndex].term !== prevLogTerm) {
        // Return current log length to help leader catch us up
        return { term: state.currentTerm, success: false, logLength: state.log.length };
      }
    }

    // delete conflicting entries and append new ones
    let insertIdx = prevLogIndex + 1;
    for (let i = 0; i < entries.length; i++) {
      const logPos = insertIdx + i;
      if (state.log[logPos] && state.log[logPos].term !== entries[i].term) {
        state.log.splice(logPos);
      }
      if (!state.log[logPos]) {
        state.log.push(entries[i]);
        log(`[${state.id}] AppendEntries: stored index=${logPos}`);
      }
    }

    // advance commit
    if (leaderCommit > state.commitIndex) {
      const newCommit = Math.min(leaderCommit, state.log.length - 1);
      advanceCommitIndex(newCommit);
    }

    return { term: state.currentTerm, success: true };
  }

  function handleHeartbeat({ term, leaderId }) {
    if (term >= state.currentTerm) {
      becomeFollower(term, leaderId);
    }
    return { term: state.currentTerm, success: true };
  }

  function handleSyncLog(body) {
    if (body && body.entries) {
      // POST /sync-log logic: Leader pushes missing entries
      if (body.term >= state.currentTerm) {
        becomeFollower(body.term, state.leaderId);
        
        let insertIdx = body.fromIndex;
        // Truncate conflicts and append
        state.log.splice(insertIdx);
        for (const entry of body.entries) {
          state.log.push(entry);
          log(`[${state.id}] Catch-Up /sync-log: stored index=${entry.index}`);
        }
        
        if (body.commitIndex > state.commitIndex) {
          advanceCommitIndex(body.commitIndex);
        }
        return { success: true };
      }
      return { success: false };
    }
    
    // GET /sync-log fallback
    return {
      term: state.currentTerm,
      log: state.log,
      commitIndex: state.commitIndex,
    };
  }

  function getStatus() {
    return {
      id: state.id,
      role: state.role,
      currentTerm: state.currentTerm,
      leaderId: state.leaderId,
      logLength: state.log.length,
      commitIndex: state.commitIndex,
    };
  }

  // ─── CLIENT (LEADER) APPEND ──────────────────────────────────────────────────

  function appendEntry(data) {
    if (state.role !== 'leader') {
      return { success: false, error: 'not leader', leaderId: state.leaderId };
    }

    const entryType = getEntryType(data);
    const entry = {
      term: state.currentTerm,
      index: state.log.length,
      data,
    };
    state.log.push(entry);
    log(`[${state.id}] Leader appended entry index=${entry.index} type=${entryType}`);

    const commitPromise = new Promise((resolve) => {
      const timer = setTimeout(() => {
        resolvePendingAppend(entry.index, {
          success: false,
          error: 'commit timeout',
          index: entry.index,
          leaderId: state.id,
        });
      }, 4000);

      const waiters = state.pendingAppends.get(entry.index) || [];
      waiters.push({ resolve, timer });
      state.pendingAppends.set(entry.index, waiters);
    });

    // Immediately replicate (in addition to heartbeat loop)
    for (const peer of state.peers) {
      sendAppendEntries(peer);
    }

    // Single node cluster can commit immediately.
    tryCommit();

    return commitPromise;
  }

  // start
  resetElectionTimer();
  log(`[${selfId}] Node started as follower`);

  return {
    handleRequestVote,
    handleAppendEntries,
    handleHeartbeat,
    handleSyncLog,
    getStatus,
    appendEntry,
    getRole: () => state.role,
    getTerm: () => state.currentTerm,
    getLog: () => state.log,
    getCommitIndex: () => state.commitIndex,
  };
}

function getEntryType(data) {
  if (data && typeof data === 'object' && typeof data.type === 'string') {
    return data.type;
  }
  return 'STROKE';
}

// ─── HTTP HELPER ─────────────────────────────────────────────────────────────

function postJSON(url, body) {
  return new Promise((resolve, reject) => {
    const data = JSON.stringify(body);
    const parsed = new URL(url);
    const options = {
      hostname: parsed.hostname,
      port: parsed.port,
      path: parsed.pathname,
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'Content-Length': Buffer.byteLength(data),
      },
      timeout: 400,
    };
    const req = http.request(options, (res) => {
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
  console.log(new Date().toISOString(), ...args);
}

module.exports = { createRaftNode };
