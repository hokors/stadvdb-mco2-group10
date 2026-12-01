// test/throughput.js - throughput + anomaly comparison across isolation levels
//
// For each isolation level it runs a mixed load for DURATION_S seconds:
//   * WRITERS workers update random "hot" rides through the real web apps (random app node),
//     so every write goes through the global lock, the local transaction and replication.
//   * READERS workers run short two-read transactions directly on the databases at the level
//     under test (the apps' own reads don't use the level, so this is where it shows up).
// Afterwards it checks that Node 1 and each ride's owner fragment still agree.
//
// Run from the repo root, with TEST_DELAY_MS=0 and USE_GLOBAL_LOCK=true on all 3 VMs:
//   node test/throughput.js
//   $env:DURATION_S=20; $env:WRITERS=16; $env:READERS=16; node test/throughput.js
//   node test/throughput.js "READ COMMITTED"        (one level only)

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
const DURATION_MS = (+process.env.DURATION_S || 15) * 1000;
const WRITERS = +process.env.WRITERS || 12;
const READERS = +process.env.READERS || 12;
const HOT = +process.env.HOT || 20;                 // number of hot rides (half Manhattan, half other)
const LOCK_LABEL = process.env.LOCK_LABEL || 'on';  // only labels results
const COLS = 'ride_id, pickup_datetime, pickup_borough, pickup_zone, trip_distance, fare_amount, payment_type';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const owner = (borough) => (borough === 'Manhattan' ? 2 : 3);
const pick = (arr) => arr[Math.floor(Math.random() * arr.length)];
const agent = new http.Agent({ keepAlive: true, maxSockets: 200 });

const pools = {};
for (const id of [1, 2, 3]) {
  const n = config.nodes[id];
  pools[id] = mysql.createPool({
    host: n.host, port: n.port, database: n.database, user: config.DB_USER, password: config.DB_PASS,
    connectionLimit: READERS + 10, dateStrings: true, connectTimeout: 5000,
  });
}

// ------------------------------------------------------------ HTTP (node:http, so port 10080 works)
function post(appNode, urlPath, form = {}) {
  const t0 = Date.now();
  const body = new URLSearchParams(form).toString();
  return new Promise((resolve) => {
    const req = http.request(APPS[appNode] + urlPath, {
      method: 'POST', agent,
      headers: { 'Content-Type': 'application/x-www-form-urlencoded', 'Content-Length': Buffer.byteLength(body) },
    }, (res) => {
      res.resume();
      res.on('end', () => {
        const loc = res.headers.location || '';
        resolve({ status: res.statusCode, ms: Date.now() - t0, warn: new URL(loc, 'http://x').searchParams.get('warn') });
      });
    });
    req.setTimeout(30000, () => req.destroy(new Error('timeout')));
    req.on('error', (e) => resolve({ status: 0, ms: Date.now() - t0, error: e.code || e.message }));
    req.end(body);
  });
}
async function setIsolation(level) {
  const rs = await Promise.all([1, 2, 3].map((n) => post(n, '/status/isolation', { level })));
  if (rs.some((r) => r.status !== 302)) throw new Error('Could not set isolation on all app nodes: ' + JSON.stringify(rs));
}
const updateRide = (app, row, fare) => post(app, `/rides/${row.ride_id}`, {
  pickup_datetime: row.pickup_datetime, pickup_zone: row.pickup_zone, trip_distance: row.trip_distance,
  fare_amount: fare, payment_type: row.payment_type,
});

// ------------------------------------------------------------ data helpers
async function pickRows() {
  const half = Math.max(1, Math.floor(HOT / 2));
  const [m] = await pools[1].query(`SELECT ${COLS} FROM rides WHERE pickup_borough = 'Manhattan' ORDER BY ride_id LIMIT ?`, [half]);
  const [o] = await pools[1].query(`SELECT ${COLS} FROM rides WHERE pickup_borough <> 'Manhattan' ORDER BY ride_id LIMIT ?`, [half]);
  const rows = [...m, ...o];
  if (rows.length < 2) throw new Error('Not enough rides found on Node 1');
  return rows;
}
async function restore(rows) {
  const cols = COLS.split(', ');
  const sql = `INSERT INTO rides (${COLS}) VALUES (${cols.map(() => '?').join(', ')})
               ON DUPLICATE KEY UPDATE ${cols.slice(1).map((c) => `${c} = VALUES(${c})`).join(', ')}`;
  for (const row of rows) {
    const own = owner(row.pickup_borough);
    const other = own === 2 ? 3 : 2;
    for (const n of [1, own]) await pools[n].query(sql, cols.map((c) => row[c]));
    await pools[other].query('DELETE FROM rides WHERE ride_id = ?', [row.ride_id]);
  }
}
async function countMismatches(rows) {
  let bad = 0;
  for (const row of rows) {
    const own = owner(row.pickup_borough);
    const other = own === 2 ? 3 : 2;
    const get = async (n) => { const [r] = await pools[n].query(`SELECT ${COLS} FROM rides WHERE ride_id = ?`, [row.ride_id]); return r[0] ? JSON.stringify(r[0]) : null; };
    const [a, b, c] = await Promise.all([get(1), get(own), get(other)]);
    if (a !== b || c !== null) bad++;
  }
  return bad;
}

// ------------------------------------------------------------ workers
async function writerLoop(ctx) {
  while (Date.now() < ctx.end) {
    const row = pick(ctx.rows);
    const fare = (Math.random() * 90 + 5).toFixed(2);
    const r = await updateRide(1 + Math.floor(Math.random() * 3), row, fare);
    const ok = r.status === 302 && !r.warn;
    ctx.w.push({ ms: r.ms, ok });
    if (!ok) { const k = r.error || (r.warn ? 'replication warning' : `HTTP ${r.status}`); ctx.werr[k] = (ctx.werr[k] || 0) + 1; }
  }
}
async function readerLoop(ctx, level) {
  while (Date.now() < ctx.end) {
    const row = pick(ctx.rows);
    const node = Math.random() < 0.5 ? 1 : owner(row.pickup_borough);
    const t0 = Date.now();
    let conn;
    try {
      conn = await pools[node].getConnection();
      await conn.query(`SET TRANSACTION ISOLATION LEVEL ${level}`);
      await conn.beginTransaction();
      const [a] = await conn.query('SELECT fare_amount FROM rides WHERE ride_id = ?', [row.ride_id]);
      await sleep(20); // window for a concurrent commit between the two reads
      const [b] = await conn.query('SELECT fare_amount FROM rides WHERE ride_id = ?', [row.ride_id]);
      await conn.commit();
      ctx.r.push({ ms: Date.now() - t0, nonrep: JSON.stringify(a) !== JSON.stringify(b) });
    } catch (e) {
      if (conn) { try { await conn.rollback(); } catch (_) { /* gone */ } }
      const k = e.code || e.message;
      ctx.rerr[k] = (ctx.rerr[k] || 0) + 1;
    } finally {
      if (conn) conn.release();
    }
  }
}

// ------------------------------------------------------------ stats
const pct = (arr, p) => { if (!arr.length) return 0; const s = [...arr].sort((x, y) => x - y); return s[Math.min(s.length - 1, Math.floor(p * s.length))]; };
const mean = (arr) => (arr.length ? arr.reduce((x, y) => x + y, 0) / arr.length : 0);
const f1 = (x) => Math.round(x * 10) / 10;

async function runLevel(level, rows) {
  await restore(rows);
  await setIsolation(level);
  const ctx = { rows, end: Date.now() + DURATION_MS, w: [], r: [], werr: {}, rerr: {} };
  const t0 = Date.now();
  await Promise.all([
    ...Array.from({ length: WRITERS }, () => writerLoop(ctx)),
    ...Array.from({ length: READERS }, () => readerLoop(ctx, level)),
  ]);
  const secs = (Date.now() - t0) / 1000;
  await sleep(1500); // let in-flight replication finish
  const mismatches = await countMismatches(rows);
  const okW = ctx.w.filter((x) => x.ok);
  const wl = okW.map((x) => x.ms);
  const rl = ctx.r.map((x) => x.ms);
  return {
    isolation: level, lock: LOCK_LABEL, seconds: f1(secs), writers: WRITERS, readers: READERS,
    writes_ok: okW.length, writes_failed: ctx.w.length - okW.length, writes_per_s: f1(okW.length / secs),
    write_mean_ms: Math.round(mean(wl)), write_p95_ms: pct(wl, 0.95),
    reads_ok: ctx.r.length, reads_failed: Object.values(ctx.rerr).reduce((x, y) => x + y, 0), reads_per_s: f1(ctx.r.length / secs),
    read_mean_ms: Math.round(mean(rl)), read_p95_ms: pct(rl, 0.95),
    non_repeatable_reads: ctx.r.filter((x) => x.nonrep).length,
    inconsistent_rides: mismatches,
    write_errors: ctx.werr, read_errors: ctx.rerr,
  };
}

(async () => {
  const levels = process.argv[2] ? [process.argv[2].toUpperCase()] : LEVELS;
  const rows = await pickRows();
  console.log(`${rows.length} hot rides, ${WRITERS} writers + ${READERS} readers, ${DURATION_MS / 1000}s per level, lock ${LOCK_LABEL}`);

  // Probe: the test delay must be off, or every write takes 3 s and the numbers mean nothing.
  const probe = await updateRide(1, rows[0], rows[0].fare_amount);
  if (probe.status !== 302) throw new Error(`Probe write failed (status ${probe.status} ${probe.error || ''})`);
  if (probe.ms > 1500) throw new Error(`A single write took ${probe.ms} ms. Set TEST_DELAY_MS=0 on all 3 VMs and restart them first.`);

  const out = path.join(__dirname, 'throughput.jsonl');
  const results = [];
  for (const level of levels) {
    console.log(`Running ${level} ...`);
    const r = await runLevel(level, rows);
    results.push(r);
    fs.appendFileSync(out, JSON.stringify(r) + '\n');
    console.log(`  ${r.writes_per_s} writes/s, ${r.reads_per_s} read tx/s, ${r.non_repeatable_reads} non-repeatable, ${r.inconsistent_rides} inconsistent rides`);
  }
  await restore(rows);
  console.table(results.map((r) => ({
    isolation: r.isolation, 'writes/s': r.writes_per_s, 'w p95 ms': r.write_p95_ms, 'reads/s': r.reads_per_s, 'r p95 ms': r.read_p95_ms,
    'non-rep': r.non_repeatable_reads, 'w fail': r.writes_failed, 'r fail': r.reads_failed, inconsistent: r.inconsistent_rides,
  })));
  for (const r of results) {
    if (Object.keys(r.write_errors).length || Object.keys(r.read_errors).length) {
      console.log(r.isolation, 'errors:', JSON.stringify({ writes: r.write_errors, reads: r.read_errors }));
    }
  }
  console.log('Raw results appended to', out);
  await Promise.all(Object.values(pools).map((p) => p.end()));
})().catch((e) => { console.error(e); process.exit(1); });