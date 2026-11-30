// src/simulate.js - /simulate page: runs Cases 1-3 from the browser and shows the final state on all 3 nodes.
// Same approach as test/cases.js: WRITES go through each node's real web app (so they use the
// global lock + replication), READS are direct DB transactions so the timing is controlled.
//
// Mount in server.js (after express.urlencoded and the res.locals middleware, before the error handler):
//     app.use(require('./src/simulate'));
const express = require('express');
const http = require('node:http');
const config = require('./config');
const db = require('./db');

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
      res.resume();
      res.on('end', () => {
        const loc = res.headers.location || '';
        resolve({ app: appNode, status: res.statusCode, ms: Date.now() - t0,
                  warn: new URL(loc, 'http://x').searchParams.get('warn') });
      });
    });
    req.setTimeout(60000, () => req.destroy(new Error('request timed out')));
    req.on('error', (e) => resolve({ app: appNode, status: 'ERR ' + e.message, ms: Date.now() - t0 }));
    req.end(body);
  });
}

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

// ---- data helpers (all through db.js) ----
async function pickRow(borough) {
  const [row] = await db.query(1, `SELECT ${COLS} FROM rides WHERE pickup_borough = ? ORDER BY ride_id LIMIT 1`, [borough]);
  if (!row) throw new Error(`No ride found for borough ${borough}`);
  return row;
}
async function restore(row, owner, other) {
  const cols = COLS.split(', ');
  const sql = `INSERT INTO rides (${COLS}) VALUES (${cols.map(() => '?').join(', ')})
               ON DUPLICATE KEY UPDATE ${cols.slice(1).map((c) => `${c} = VALUES(${c})`).join(', ')}`;
  for (const n of [1, owner]) await db.query(n, sql, cols.map((c) => row[c]));
  await db.query(other, 'DELETE FROM rides WHERE ride_id = ?', [row.ride_id]);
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

// ---- the cases ----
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

router.get('/simulate', (req, res) => {
  res.render('simulate', {
    levels: config.ISOLATION_LEVELS,
    lock: process.env.USE_GLOBAL_LOCK !== 'false',
    delay: +process.env.TEST_DELAY_MS || 0,
  });
});

module.exports = router;