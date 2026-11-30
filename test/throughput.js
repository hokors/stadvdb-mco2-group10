// test/throughput.js - throughput test per isolation level.
// Run from repo root on your laptop with TEST_DELAY_MS=0 on all 3 VMs:
//   node test/throughput.js            (all 4 levels, 3 runs each, 100 requests)
//   node test/throughput.js 50 "READ COMMITTED"   (requests, one level)
//
// ASSUMPTIONS - check these against test/cases.js before running:
//  1. mysql2 is installed and src/config exports { DB_USER, DB_PASS, nodes }
//     where nodes[i] = { host, port, database } (adjust NODE_CONF below if not).
//  2. Reads  = GET  /rides/<id> on the app.
//  3. Writes = POST /rides/<id> with form fields (fare). Open the edit page in
//     the browser, press F12 > Network, save once, and copy the real method,
//     URL and field names into WRITE below.

require('dotenv').config();

const http = require('node:http');
const mysql = require('mysql2/promise');

const HOST = '103.231.240.136';
const APP = [10079, 10080, 10081];            // app ports, Node 1..3
const LEVELS = ['READ UNCOMMITTED', 'READ COMMITTED', 'REPEATABLE READ', 'SERIALIZABLE'];
const TOTAL = +process.argv[2] || 100;         // requests per run
const ONLY = process.argv[3];
const RUNS = 3;
const WRITE_RATIO = 0.3;                       // 30% writes, 70% reads
const TEST_RIDES = [];                         // fill with 5-10 ride IDs that exist on Node 1 (and their borough), or leave empty to auto-pick
const WRITE = (id, n) => ({
  method: 'POST',
  path: `/rides/${id}`,
  body: new URLSearchParams({
    pickup_datetime: '2025-12-31T23:37:04',
    pickup_zone: 'East Village',
    trip_distance: '0.92',
    fare_amount: (5 + (n % 50)).toFixed(2),
    payment_type: 'Credit card',
  }).toString(),
});


function nodeConf(i) {
  const n = i + 1;
  return {
    host: process.env[`NODE${n}_HOST`],
    port: +process.env[`NODE${n}_PORT`],
    user: process.env.DB_USER,
    password: process.env.DB_PASS,
    database: process.env[`NODE${n}_DB`] || 'mco2',
  };
}

async function setLevel(level) {
  for (let i = 0; i < 3; i++) {
    const c = await mysql.createConnection(nodeConf(i));
    await c.query(`SET GLOBAL TRANSACTION ISOLATION LEVEL ${level}`);
    await c.end();
  }
}

async function pickRides() {
  if (TEST_RIDES.length) return TEST_RIDES;
  const c = await mysql.createConnection(nodeConf(0));
  const [rows] = await c.query('SELECT ride_id FROM rides ORDER BY ride_id LIMIT 10');
  await c.end();
  return rows.map(r => r.ride_id);
}

function request(port, { method = 'GET', path, body }) {
  return new Promise(resolve => {
    const t0 = process.hrtime.bigint();
    const req = http.request({ host: HOST, port, path, method, timeout: 30000,
      headers: body ? { 'Content-Type': 'application/x-www-form-urlencoded',
                        'Content-Length': Buffer.byteLength(body) } : {} }, res => {
      let data = '';
      res.on('data', d => (data += d));
      res.on('end', () => {
        const ms = Number(process.hrtime.bigint() - t0) / 1e6;
        const loc = res.headers.location || '';
        const warn = /replication|failed/i.test(loc) || /replication failed/i.test(data);
        resolve({ ms, ok: res.statusCode < 400 && !warn });
      });
    });
    req.on('timeout', () => { req.destroy(); });
    req.on('error', () => resolve({ ms: 0, ok: false }));
    if (body) req.write(body);
    req.end();
  });
}

async function run(level, rides) {
  const jobs = [];
  for (let i = 0; i < TOTAL; i++) {
    const id = rides[i % rides.length];
    const port = APP[i % 3];
    const isWrite = Math.random() < WRITE_RATIO;
    // all node ports serve every ride (central holds all); writes go to Node 1 for simplicity
    jobs.push(isWrite
      ? () => request(APP[0], WRITE(id, i))
      : () => request(port, { path: `/rides/${id}` }));
  }
  const t0 = Date.now();
  const res = await Promise.all(jobs.map(j => j()));   // all fired concurrently
  const secs = (Date.now() - t0) / 1000;
  const lat = res.filter(r => r.ms).map(r => r.ms);
  const failures = res.filter(r => !r.ok).length;
  return {
    level, requests: TOTAL, seconds: +secs.toFixed(2),
    rps: +(TOTAL / secs).toFixed(2),
    avg_ms: +(lat.reduce((a, b) => a + b, 0) / (lat.length || 1)).toFixed(1),
    failures,
  };
}

(async () => {
  const rides = await pickRides();
  const levels = ONLY ? [ONLY] : LEVELS;
  const out = [];
  for (const level of levels) {
    await setLevel(level);
    for (let r = 1; r <= RUNS; r++) {
      const row = { ...(await run(level, rides)), run: r };
      out.push(row);
      console.log(JSON.stringify(row));
      require('node:fs').appendFileSync('test/throughput.jsonl', JSON.stringify(row) + '\n');
    }
  }
  await setLevel('REPEATABLE READ');   // restore MySQL default
  console.log('\nlevel | avg rps | avg ms | failures');
  for (const level of levels) {
    const rs = out.filter(o => o.level === level);
    const m = k => (rs.reduce((a, b) => a + b[k], 0) / rs.length).toFixed(1);
    console.log(`${level} | ${m('rps')} | ${m('avg_ms')} | ${rs.reduce((a, b) => a + b.failures, 0)}`);
  }
})();