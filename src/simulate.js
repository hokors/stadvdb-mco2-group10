// src/simulate.js - /simulate page:
//   1) Concurrency & replication simulator (Step 3, Cases 1-3)
//   2) Global failure & recovery simulator (Step 4, Cases 1-4)
const express = require('express');
const http = require('node:http');
const config = require('./config');
const db = require('./db');
const replication = require('./replication');

const router = express.Router();
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const COLS = 'ride_id, pickup_datetime, pickup_borough, pickup_zone, trip_distance, fare_amount, payment_type';

// Where each node's web app can be reached FROM a VM. Default: the node's internal IP on port 80.
// Override with APP1_URL / APP2_URL / APP3_URL in .env if needed.
const appUrl = (n) => process.env[`APP${n}_URL`] || `http://${config.nodes[n].host}:${process.env.SIM_APP_PORT || 80}`;

function post(appNode, urlPath, form = {}) {
  const t0 = Date.now();
  const body = new URLSearchParams(form).toString();
  return new Promise((resolve) => {
    const req = http.request(appUrl(appNode) + urlPath, {
      method: 'POST',
      headers: { 'Content-Type': 'application/x-www-form-urlencoded', 'Content-Length': Buffer.byteLength(body) },
    }, (res) => {
      let raw = '';
      res.setEncoding('utf8');
      res.on('data', (chunk) => { raw += chunk; });
      res.on('end', () => {
        const loc = res.headers.location || '';
        const idMatch = loc.match(/\/rides\/(\d+)/);
        resolve({
          app: appNode,
          status: res.statusCode,
          ms: Date.now() - t0,
          location: loc,
          rideId: idMatch ? +idMatch[1] : null,
          warn: new URL(loc, 'http://x').searchParams.get('warn'),
          body: raw,
        });
      });
    });
    req.setTimeout(60000, () => req.destroy(new Error('request timed out')));
    req.on('error', (e) => resolve({ app: appNode, status: 'ERR ' + e.message, ms: Date.now() - t0 }));
    req.end(body);
  });
}

function getHttp(appNode, urlPath) {
  const t0 = Date.now();
  return new Promise((resolve) => {
    const req = http.get(appUrl(appNode) + urlPath, (res) => {
      res.resume();
      res.on('end', () => resolve({ app: appNode, status: res.statusCode, ms: Date.now() - t0 }));
    });
    req.setTimeout(15000, () => req.destroy(new Error('request timed out')));
    req.on('error', (e) => resolve({ app: appNode, status: 'ERR ' + e.message, ms: Date.now() - t0 }));
  });
}

const httpInsert = (app, borough, fare) => post(app, '/rides', {
  pickup_datetime: '2025-06-15 12:30:00',
  pickup_borough: borough,
  pickup_zone: 'Recovery Sim Zone',
  trip_distance: 3.5,
  fare_amount: fare,
  payment_type: 'Credit card',
});
const httpUpdate = (app, row, fare) => post(app, `/rides/${row.ride_id}`, {
  pickup_datetime: row.pickup_datetime, pickup_zone: row.pickup_zone, trip_distance: row.trip_distance,
  fare_amount: fare, payment_type: row.payment_type,
});
const httpDelete = (app, row) => post(app, `/rides/${row.ride_id}/delete`);
const httpWrite = (w, row) => (w.op === 'delete' ? httpDelete(w.app, row) : httpUpdate(w.app, row, w.fare));

async function setIsolation(level) {
  db.setIsolationLevel(level);                                   // this app (used by the readers below)
  const rs = await Promise.all([1, 2, 3].map((n) => post(n, '/status/isolation', { level })));
  const bad = rs.filter((r) => r.status !== 302);
  if (bad.length) throw new Error('Could not set isolation level on every app node: ' + JSON.stringify(bad));
}

async function setClusterNodeDown(targetNode, down) {
  db.setNodeSimulatedDown(targetNode, down);
  await Promise.all([1, 2, 3].map((n) =>
    post(n, '/status/node-state?json=1', { node: targetNode, down: down ? '1' : '0', localOnly: '1' })
  ));
}

// ---- data helpers (all through db.js) ----
async function pickRow(borough) {
  const [row] = await db.query(1, `SELECT ${COLS} FROM rides WHERE pickup_borough = ? ORDER BY ride_id LIMIT 1`, [borough]);
  if (!row) throw new Error(`No ride found for borough ${borough}`);
  return row;
}
async function pickTwoRows(borough) {
  const rows = await db.query(1, `SELECT ${COLS} FROM rides WHERE pickup_borough = ? ORDER BY ride_id LIMIT 2`, [borough]);
  if (rows.length < 2) throw new Error(`Need at least 2 rides for borough ${borough}`);
  return rows;
}
async function restore(row, owner, other) {
  const cols = COLS.split(', ');
  const sql = `INSERT INTO rides (${COLS}) VALUES (${cols.map(() => '?').join(', ')})
               ON DUPLICATE KEY UPDATE ${cols.slice(1).map((c) => `${c} = VALUES(${c})`).join(', ')}`;
  for (const n of [1, owner]) await db.query(n, sql, cols.map((c) => row[c]));
  await db.query(other, 'DELETE FROM rides WHERE ride_id = ?', [row.ride_id]);
}
async function deleteEverywhere(rideId) {
  if (!rideId) return;
  for (const n of [1, 2, 3]) {
    await db.query(n, 'DELETE FROM rides WHERE ride_id = ?', [rideId]).catch(() => {});
  }
}
async function snapshot(id) {
  const s = {};
  for (const n of [1, 2, 3]) {
    try {
      const [r] = await db.query(n, `SELECT ${COLS} FROM rides WHERE ride_id = ?`, [id]);
      s[n] = r || null;
    } catch (e) { s[n] = { error: e.message }; }
  }
  return s;
}
const fare = (r) => (r === null ? null : r.error ? 'ERR' : Number(r.fare_amount));

// One reader transaction: first read at firstAt ms, second at secondAt ms (relative to t0).
function reader(nodeId, rideId, t0, firstAt, secondAt) {
  return db.withTransaction(nodeId, async (conn) => {
    const read = async () => {
      const s = Date.now();
      const [r] = await conn.query('SELECT fare_amount FROM rides WHERE ride_id = ?', [rideId]);
      return { v: r[0] ? Number(r[0].fare_amount) : 'DELETED', waited: Date.now() - s };
    };
    await sleep(Math.max(0, firstAt - (Date.now() - t0)));
    const a = await read();
    await sleep(Math.max(0, secondAt - (Date.now() - t0)));
    const b = await read();
    return { node: nodeId, first: a.v, second: b.v, blockedMs: a.waited };
  });
}

// ---- Step 3: Concurrency cases (1-3) ----
async function runCase(kase, variant, level, borough) {
  const delay = +process.env.TEST_DELAY_MS || 0;
  const owner = borough === 'Manhattan' ? 2 : 3;
  const other = owner === 2 ? 3 : 2;
  const row = await pickRow(borough);
  const log = [];
  const t0 = Date.now();
  const say = (m) => log.push(`${((Date.now() - t0) / 1000).toFixed(1)}s  ${m}`);

  await setIsolation(level);
  await restore(row, owner, other);
  await sleep(300);
  say(`Test ride ${row.ride_id} (${borough}, owner Node ${owner}), baseline fare ${row.fare_amount}, isolation ${level}`);

  if (kase === 1) {
    say('Four reader transactions start together: 2 on Node 1, 2 on Node ' + owner);
    const rs = await Promise.all([1, 1, owner, owner].map((n) => reader(n, row.ride_id, Date.now(), 200, 1200)));
    rs.forEach((r) => say(`Node ${r.node} read ${r.first}, then ${r.second} (waited ${r.blockedMs} ms)`));
  } else if (kase === 2) {
    const op = variant === 'delete' ? 'delete' : 'update';
    const app = variant === 'central' ? 1 : owner;
    say(`Writer: ${op} on the app of Node ${app}; readers on Node 1 and Node ${owner} read mid-write`);
    const tw = Date.now();
    const settled = await Promise.allSettled([
      httpWrite({ app, op, fare: 777.77 }, row),
      ...[1, owner].map((n) => reader(n, row.ride_id, tw, Math.round(delay / 2), delay + 1500)),
    ]);
    const w = settled[0].value;
    settled.slice(1).forEach((s) => say(s.value
      ? `Node ${s.value.node} read ${s.value.first}, then ${s.value.second} (waited ${s.value.blockedMs} ms)`
      : 'reader error: ' + s.reason.message));
    say(`Writer finished: HTTP ${w.status} in ${w.ms} ms${w.warn ? ' WARNING: ' + w.warn : ''}`);
  } else {
    const writers = variant === 'delete'
      ? [{ app: owner, op: 'update', fare: 222.22 }, { app: 1, op: 'delete' }]
      : [{ app: 1, op: 'update', fare: 111.11 }, { app: owner, op: 'update', fare: 222.22 }, { app: other, op: 'update', fare: 333.33 }];
    say('Writers start together: ' + writers.map((w) => `${w.op} via Node ${w.app}`).join(', '));
    const rs = await Promise.all(writers.map((w) => httpWrite(w, row)));
    rs.forEach((r, i) => say(`${writers[i].op} via Node ${r.app} finished in ${(r.ms / 1000).toFixed(1)} s (HTTP ${r.status})${r.warn ? ' WARNING: ' + r.warn : ''}`));
  }

  await sleep(800);                                              // let replication settle
  const snap = await snapshot(row.ride_id);
  const consistent = JSON.stringify(snap[1]) === JSON.stringify(snap[owner]) && snap[other] === null;
  say('Final state read from every node');
  await restore(row, owner, other);                              // so the page can be rerun
  return {
    ride: row.ride_id, owner, log, consistent,
    final: [1, 2, 3].map((n) => ({
      node: n, fare: fare(snap[n]), present: snap[n] !== null,
      note: snap[n] === null ? (n === other ? 'not stored here (correct)' : 'row missing') : snap[n].error || '',
    })),
  };
}

// ---- Step 4: Global failure & recovery cases (1-4) ----
async function runRecoveryCase(scenario, borough) {
  const owner = borough === 'Manhattan' ? 2 : 3;
  const other = owner === 2 ? 3 : 2;
  const centralFails = scenario !== 'fragment';
  const failedNode = centralFails ? 1 : owner;
  const activeApp = centralFails ? owner : 1;

  // Ensure all nodes start online before picking baseline rows.
  for (const n of [1, 2, 3]) await setClusterNodeDown(n, false);
  const [rowUpdate, rowDelete] = await pickTwoRows(borough);
  await restore(rowUpdate, owner, other);
  await restore(rowDelete, owner, other);

  const log = [];
  const t0 = Date.now();
  const say = (m) => log.push(`${((Date.now() - t0) / 1000).toFixed(1)}s  ${m}`);
  let insertedId = null;

  try {
    say(centralFails
      ? `Cases #1 & #2: Node 1 (Central) fails; concurrent writes & reads execute via Node ${activeApp} (${borough})`
      : `Cases #3 & #4: Node ${failedNode} (${borough} fragment) fails; concurrent writes & reads execute via Node 1 (Central)`);
    say(`Baseline rides: update ride ${rowUpdate.ride_id} ($${rowUpdate.fare_amount}), delete ride ${rowDelete.ride_id} ($${rowDelete.fare_amount})`);

    // Phase A: Take failedNode offline and run concurrent writes + reads (Case #1 or Case #3).
    await setClusterNodeDown(failedNode, true);
    say(`Node ${failedNode} is now OFFLINE`);

    const [updRes, insRes, delRes, readSearch, readPage] = await Promise.all([
      httpUpdate(activeApp, rowUpdate, 888.88),
      httpInsert(activeApp, borough, 55.55),
      httpDelete(activeApp, rowDelete),
      getHttp(activeApp, `/rides?borough=${encodeURIComponent(borough)}`),
      getHttp(activeApp, `/rides/${rowUpdate.ride_id}`),
    ]);
    insertedId = insRes.rideId;

    say(`Concurrent UPDATE ride ${rowUpdate.ride_id} -> $888.88 via Node ${activeApp}: HTTP ${updRes.status} (${updRes.ms} ms)`);
    say(`Concurrent INSERT ride ${insertedId || '?'} ($55.55) via Node ${activeApp}: HTTP ${insRes.status} (${insRes.ms} ms)`);
    say(`Concurrent DELETE ride ${rowDelete.ride_id} via Node ${activeApp}: HTTP ${delRes.status} (${delRes.ms} ms)`);
    say(`Concurrent user READs while Node ${failedNode} is down: search HTTP ${readSearch.status}, detail HTTP ${readPage.status} (users shielded)`);

    const duringOutage = await replication.getRecoveryStatus(20);
    const trackedIds = new Set([rowUpdate.ride_id, rowDelete.ride_id, insertedId].filter(Boolean));
    const pendingEntries = duringOutage.logs.filter((l) => l.status === 'PENDING' && trackedIds.has(+l.ride_id));
    say(`Recovery log check while Node ${failedNode} is offline: ${pendingEntries.length} PENDING write(s) durably recorded on Node ${activeApp}`);

    // Phase B: Bring failedNode back online and recover while concurrent reads run (Case #2 or Case #4).
    await setClusterNodeDown(failedNode, false);
    say(`Node ${failedNode} is back ONLINE; triggering recovery replay alongside concurrent readers`);

    const [recRes] = await Promise.all([
      post(activeApp, '/status/recover?json=1'),
      replication.runRecoveryPass({ allNodes: true }),
      getHttp(activeApp, `/rides/${rowUpdate.ride_id}`),
      getHttp(1, `/reports`),
    ]);
    await sleep(300);

    const afterRecovery = await replication.getRecoveryStatus(20);
    const trackedLogs = afterRecovery.logs.filter((l) => trackedIds.has(+l.ride_id));
    say(`Recovery pass finished (HTTP ${recRes.status}); pending entries remaining for test rides: ${trackedLogs.filter((l) => l.status === 'PENDING').length}`);

    const snapUpd = await snapshot(rowUpdate.ride_id);
    const snapIns = insertedId ? await snapshot(insertedId) : { 1: null, 2: null, 3: null };
    const snapDel = await snapshot(rowDelete.ride_id);

    const updOk = JSON.stringify(snapUpd[1]) === JSON.stringify(snapUpd[owner])
      && fare(snapUpd[1]) === 888.88 && snapUpd[other] === null;
    const insOk = insertedId !== null
      && JSON.stringify(snapIns[1]) === JSON.stringify(snapIns[owner])
      && fare(snapIns[1]) === 55.55 && snapIns[other] === null;
    const delOk = snapDel[1] === null && snapDel[owner] === null && snapDel[other] === null;
    const consistent = updOk && insOk && delOk;

    say(`Post-recovery verification: update=${updOk ? 'OK' : 'MISMATCH'}, insert=${insOk ? 'OK' : 'MISMATCH'}, delete=${delOk ? 'OK' : 'MISMATCH'}`);

    return {
      scenario,
      borough,
      failedNode,
      owner,
      consistent,
      log,
      logs: trackedLogs.map((l) => ({
        logId: l.log_id,
        route: `Node ${l.source_node} -> Node ${l.target_node}`,
        op: l.op,
        rideId: l.ride_id,
        status: l.status,
        createdAt: l.created_at,
        appliedAt: l.applied_at || '-',
      })),
      checks: [
        {
          label: `Updated ride ${rowUpdate.ride_id}`,
          n1: fare(snapUpd[1]),
          n2: fare(snapUpd[2]),
          n3: fare(snapUpd[3]),
          ok: updOk,
        },
        {
          label: `Inserted ride ${insertedId || '(none)'}`,
          n1: fare(snapIns[1]),
          n2: fare(snapIns[2]),
          n3: fare(snapIns[3]),
          ok: insOk,
        },
        {
          label: `Deleted ride ${rowDelete.ride_id}`,
          n1: snapDel[1] === null ? 'DELETED' : fare(snapDel[1]),
          n2: snapDel[2] === null ? 'DELETED' : fare(snapDel[2]),
          n3: snapDel[3] === null ? 'DELETED' : fare(snapDel[3]),
          ok: delOk,
        },
      ],
    };
  } finally {
    await setClusterNodeDown(failedNode, false).catch(() => {});
    await deleteEverywhere(insertedId);
    await restore(rowUpdate, owner, other).catch(() => {});
    await restore(rowDelete, owner, other).catch(() => {});
  }
}

let busy = false;
router.post('/simulate/run', async (req, res) => {
  if (busy) return res.status(409).json({ error: 'A simulation is already running.' });
  busy = true;
  try {
    const kase = +req.query.case;
    const level = config.ISOLATION_LEVELS.includes(req.query.level) ? req.query.level : 'REPEATABLE READ';
    const borough = req.query.borough === 'Brooklyn' ? 'Brooklyn' : 'Manhattan';
    if (![1, 2, 3].includes(kase)) return res.status(400).json({ error: 'bad case' });
    res.json(await runCase(kase, req.query.variant, level, borough));
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: e.message });
  } finally { busy = false; }
});

router.post('/simulate/recovery', async (req, res) => {
  if (busy) return res.status(409).json({ error: 'A simulation is already running.' });
  busy = true;
  try {
    const scenario = req.query.scenario === 'fragment' ? 'fragment' : 'central';
    const borough = req.query.borough === 'Brooklyn' ? 'Brooklyn' : 'Manhattan';
    res.json(await runRecoveryCase(scenario, borough));
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: e.message });
  } finally { busy = false; }
});

router.get('/simulate', (req, res) => {
  res.render('simulate', {
    levels: config.ISOLATION_LEVELS,
    lock: process.env.USE_GLOBAL_LOCK !== 'false',
    delay: +process.env.TEST_DELAY_MS || 0,
  });
});

module.exports = router;
