// test/cases.js - concurrency + replication test harness (Step 3, Cases 1-3)
//
// Run from the repo root on your laptop (Node 18+), using the same .env as local dev:
//   node test/cases.js                       all cases x all isolation levels x 3 runs
//   node test/cases.js 2                     only Case 2
//   node test/cases.js 3 "READ COMMITTED"    Case 3 at one isolation level
//
// WRITES go through the real web app (so they exercise the global lock + replication).
// READS are direct DB transactions on a chosen node, so we control the timing and can see
// exactly what each isolation level returns while a write is still in flight.
//
// Before running: start every app node with TEST_DELAY_MS=3000 (same value as here) so each
// write holds its transaction open for 3 s and the overlap is deterministic.
// Set LOCK_LABEL=off here when the app nodes run with USE_GLOBAL_LOCK=false (only labels results).

const fs = require('fs');
const http = require('http');
const path = require('path');
const mysql = require('mysql2/promise');
const config = require('../src/config');

const APPS = {
  1: process.env.APP1_URL || 'http://103.231.240.136:10079',
  2: process.env.APP2_URL || 'http://103.231.240.136:10080',
  3: process.env.APP3_URL || 'http://103.231.240.136:10081',
};
const LEVELS = ['READ UNCOMMITTED', 'READ COMMITTED', 'REPEATABLE READ', 'SERIALIZABLE'];
const RUNS = +process.env.RUNS || 3;
const DELAY_MS = +process.env.TEST_DELAY_MS || 3000;
const LOCK_LABEL = process.env.LOCK_LABEL || 'on';
const BOROUGH = process.env.BOROUGH || 'Manhattan';
const OWNER = BOROUGH === 'Manhattan' ? 2 : 3;   // node holding this borough's fragment
const OTHER = OWNER === 2 ? 3 : 2;               // node that must NOT hold the row
const COLS = 'ride_id, pickup_datetime, pickup_borough, pickup_zone, trip_distance, fare_amount, payment_type';
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// ---------------------------------------------------------------- DB helpers
async function connect(nodeId) {
  const n = config.nodes[nodeId];
  return mysql.createConnection({
    host: n.host, port: n.port, database: n.database,
    user: config.DB_USER, password: config.DB_PASS, dateStrings: true,
  });
}
async function run(nodeId, sql, params = []) {
  const c = await connect(nodeId);
  try { const [r] = await c.query(sql, params); return r; } finally { await c.end(); }
}
async function pickRow() {
  const [row] = await run(1, `SELECT ${COLS} FROM rides WHERE pickup_borough = ? ORDER BY ride_id LIMIT 1`, [BOROUGH]);
  if (!row) throw new Error(`No ride found for borough ${BOROUGH}`);
  return row;
}
// Put the test row back to its baseline on Node 1 + owner node (bypasses the app on purpose).
async function restore(row) {
  const cols = COLS.split(', ');
  const sql = `INSERT INTO rides (${COLS}) VALUES (${cols.map(() => '?').join(', ')})
               ON DUPLICATE KEY UPDATE ${cols.slice(1).map((c) => `${c} = VALUES(${c})`).join(', ')}`;
  for (const n of [1, OWNER]) await run(n, sql, cols.map((c) => row[c]));
  await run(OTHER, 'DELETE FROM rides WHERE ride_id = ?', [row.ride_id]);
}
async function snapshot(id) {
  const s = {};
  for (const n of [1, 2, 3]) {
    const [r] = await run(n, `SELECT ${COLS} FROM rides WHERE ride_id = ?`, [id]);
    s[n] = r ? JSON.stringify(r) : null;
  }
  return s;
}
// Consistent = Node 1 identical to the owner fragment (both missing counts), other fragment empty.
const isConsistent = (s) => s[1] === s[OWNER] && s[OTHER] === null;
const fareOf = (s) => (s ? Number(JSON.parse(s).fare_amount) : 'DELETED');

// One reader transaction: first read at firstAt ms, second read at secondAt ms (relative to t0).
async function reader(nodeId, level, rideId, t0, firstAt, secondAt) {
  const c = await connect(nodeId);
  try {
    await c.query(`SET TRANSACTION ISOLATION LEVEL ${level}`);
    await c.beginTransaction();
    const read = async () => {
      const s = Date.now();
      const [r] = await c.query('SELECT fare_amount FROM rides WHERE ride_id = ?', [rideId]);
      return { v: r[0] ? Number(r[0].fare_amount) : 'DELETED', waited: Date.now() - s };
    };
    await sleep(Math.max(0, firstAt - (Date.now() - t0)));
    const a = await read();
    await sleep(Math.max(0, secondAt - (Date.now() - t0)));
    const b = await read();
    await c.commit();
    return { node: nodeId, first: a.v, second: b.v, blockedMs: a.waited };
  } finally { await c.end(); }
}

// ---------------------------------------------------------------- app (HTTP) helpers
// Uses node:http (not fetch) because fetch refuses "unsafe" ports such as 10080.
// node:http never follows redirects, so we see the app's 302/404/503 directly.
function post(appNode, urlPath, form = {}) {
  const t0 = Date.now();
  const body = new URLSearchParams(form).toString();
  return new Promise((resolve, reject) => {
    const req = http.request(APPS[appNode] + urlPath, {
      method: 'POST',
      headers: { 'Content-Type': 'application/x-www-form-urlencoded', 'Content-Length': Buffer.byteLength(body) },
    }, (res) => {
      res.resume();
      res.on('end', () => {
        const loc = res.headers.location || '';
        resolve({ app: appNode, status: res.statusCode, ms: Date.now() - t0, warn: new URL(loc, 'http://x').searchParams.get('warn') });
      });
    });
    req.setTimeout(60000, () => req.destroy(new Error('request timed out')));
    req.on('error', reject);
    req.end(body);
  });
}
async function setIsolation(level) {
  const rs = await Promise.all([1, 2, 3].map((n) => post(n, '/status/isolation', { level })));
  if (rs.some((r) => r.status !== 302)) throw new Error('Could not set isolation level on all app nodes: ' + JSON.stringify(rs));
}
const httpUpdate = (app, row, fare) => post(app, `/rides/${row.ride_id}`, {
  pickup_datetime: row.pickup_datetime, pickup_zone: row.pickup_zone, trip_distance: row.trip_distance,
  fare_amount: fare, payment_type: row.payment_type,
});
const httpDelete = (app, row) => post(app, `/rides/${row.ride_id}/delete`);
const httpWrite = (w, row) => (w.op === 'delete' ? httpDelete(w.app, row) : httpUpdate(w.app, row, w.fare));

// ---------------------------------------------------------------- the three cases
// Case 1: read-read. Two concurrent reader transactions on Node 1 and two on the owner node.
async function case1(level, row) {
  const t0 = Date.now();
  const rs = await Promise.all([1, 1, OWNER, OWNER].map((n) => reader(n, level, row.ride_id, t0, 200, 1200)));
  const base = Number(row.fare_amount);
  return {
    ok: rs.every((r) => r.first === base && r.second === base),
    detail: rs.map((r) => `N${r.node}:${r.first}/${r.second}(${r.blockedMs}ms)`).join(' '),
  };
}

// Case 2: one write through the app while readers on Node 1 and the owner node read mid-write.
async function case2(level, row, v) {
  const t0 = Date.now();
  const newVal = v.op === 'delete' ? 'DELETED' : 777.77;
  const quick = DELAY_MS / 4;
  const settled = await Promise.allSettled([
    httpWrite({ app: v.app, op: v.op, fare: 777.77 }, row),
    ...[1, OWNER].map((n) => reader(n, level, row.ride_id, t0, Math.round(DELAY_MS / 2), DELAY_MS + 1500)),
  ]);
  const w = settled[0].value || { status: 'ERR ' + settled[0].reason.message, ms: 0 };
  const rs = settled.slice(1).map((s) => s.value || { error: s.reason.message });
  await sleep(500);
  const snap = await snapshot(row.ride_id);
  const flags = (r) => r.error ? 'ERR ' + r.error : ([
    r.first === newVal && r.blockedMs < quick ? 'DIRTY' : null,
    r.first !== r.second ? 'NON-REPEATABLE' : null,
    r.blockedMs >= quick ? `BLOCKED ${r.blockedMs}ms` : null,
  ].filter(Boolean).join('+') || 'clean');
  return {
    ok: isConsistent(snap) && w.status === 302 && !w.warn,
    detail: rs.map((r) => `N${r.node}: ${r.first}->${r.second} [${flags(r)}]`).join(' | ')
      + ` | writer@app${v.app} ${w.status} ${w.ms}ms${w.warn ? ' WARN[' + w.warn + ']' : ''} | final=${fareOf(snap[1])}`,
  };
}

// Case 3: several writers on the same row at the same time, through different app nodes.
async function case3(level, row, v) {
  const settled = await Promise.allSettled(v.writers.map((w) => httpWrite(w, row)));
  const rs = settled.map((s, i) => s.value || { app: v.writers[i].app, status: 'ERR ' + s.reason.message, ms: 0 });
  await sleep(500);
  const snap = await snapshot(row.ride_id);
  const okStatus = rs.every((r) => (r.status === 302 || r.status === 404) && !r.warn);
  return {
    ok: isConsistent(snap) && okStatus,
    detail: rs.map((r, i) => `app${r.app} ${v.writers[i].op}->${r.status}/${r.ms}ms${r.warn ? ' WARN[' + r.warn + ']' : ''}`).join(' | ')
      + ` | N1=${fareOf(snap[1])} N${OWNER}=${fareOf(snap[OWNER])}`,
  };
}

const CASES = {
  1: { fn: case1, variants: [{ name: 'read x read' }] },
  2: { fn: case2, variants: [
    { name: 'update @owner app', op: 'update', app: OWNER },
    { name: 'update @central app', op: 'update', app: 1 },
    { name: 'delete @owner app', op: 'delete', app: OWNER },
  ] },
  3: { fn: case3, variants: [
    { name: '3 concurrent updates', writers: [
      { app: 1, op: 'update', fare: 111.11 }, { app: OWNER, op: 'update', fare: 222.22 }, { app: OTHER, op: 'update', fare: 333.33 }] },
    { name: 'update vs delete', writers: [{ app: OWNER, op: 'update', fare: 222.22 }, { app: 1, op: 'delete' }] },
  ] },
};

// ---------------------------------------------------------------- main
(async () => {
  const [which = 'all', lvlArg = 'all'] = process.argv.slice(2);
  const levels = lvlArg === 'all' ? LEVELS : [lvlArg.toUpperCase()];
  const cases = which === 'all' ? [1, 2, 3] : [+which];
  const row = await pickRow();
  console.log(`Test ride ${row.ride_id} (${BOROUGH}, owner Node ${OWNER}), baseline fare ${row.fare_amount}, delay ${DELAY_MS}ms, lock ${LOCK_LABEL}`);
  const out = path.join(__dirname, 'results.jsonl');
  const records = [];

  for (const c of cases) {
    for (const level of levels) {
      await setIsolation(level);
      for (const v of CASES[c].variants) {
        for (let runNo = 1; runNo <= RUNS; runNo++) {
          await restore(row);
          await sleep(300);
          const t = Date.now();
          let r;
          try { r = await CASES[c].fn(level, row, v); } catch (e) { r = { ok: false, detail: 'ERROR ' + e.message }; }
          const rec = { case: c, variant: v.name, isolation: level, lock: LOCK_LABEL, run: runNo,
            consistent: r.ok, totalMs: Date.now() - t, detail: r.detail };
          records.push(rec);
          fs.appendFileSync(out, JSON.stringify(rec) + '\n');
          console.log(`[Case ${c}] ${level} | ${v.name} | run ${runNo} | ${r.ok ? 'CONSISTENT' : 'INCONSISTENT'} | ${r.detail}`);
        }
      }
    }
  }
  await restore(row);
  console.table(records.map(({ case: c, variant, isolation, lock, run, consistent, totalMs }) =>
    ({ case: c, variant, isolation, lock, run, consistent, totalMs })));
  console.log('Raw results appended to', out);
})().catch((e) => { console.error(e); process.exit(1); });