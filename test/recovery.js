// test/recovery.js - Global Failure & Recovery test harness (Step 4, Cases 1-4)
//
// Run from the repo root (Node 18+), using the same .env as local dev / test/cases.js:
//   node test/recovery.js                 all 4 cases (Manhattan + Brooklyn variants) x 3 runs
//   node test/recovery.js 1               only Cases #1 & #2 (Central failure & recovery)
//   node test/recovery.js 3               only Cases #3 & #4 (Fragment failure & recovery)
//
// Fault control modes (set FAULT_MODE in env):
//   sim    (default) toggles simulated node failure on all 3 web apps via /status/node-state
//   manual prompts you to run `systemctl stop mysql` / `systemctl start mysql` on the target VM
//   ssh    runs `ssh <NODE_X_SSH> "systemctl stop/start mysql"` automatically

const fs = require('fs');
const http = require('http');
const path = require('path');
const readline = require('readline');
const { execSync } = require('child_process');
const mysql = require('mysql2/promise');
const config = require('../src/config');

const APPS = {
  1: process.env.APP1_URL || 'http://103.231.240.136:10079',
  2: process.env.APP2_URL || 'http://103.231.240.136:10080',
  3: process.env.APP3_URL || 'http://103.231.240.136:10081',
};

const RUNS = +process.env.RUNS || 3;
const FAULT_MODE = (process.env.FAULT_MODE || 'sim').toLowerCase();
const RECOVERY_WAIT_TIMEOUT_MS = +process.env.RECOVERY_WAIT_TIMEOUT_MS || 10000;
const COLS = 'ride_id, pickup_datetime, pickup_borough, pickup_zone, trip_distance, fare_amount, payment_type';
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// ---------------------------------------------------------------- DB helpers
async function connect(nodeId) {
  const n = config.nodes[nodeId];
  return mysql.createConnection({
    host: n.host,
    port: n.port,
    database: n.database,
    user: config.DB_USER,
    password: config.DB_PASS,
    dateStrings: true,
    connectTimeout: 3000,
  });
}

async function runSql(nodeId, sql, params = []) {
  const c = await connect(nodeId);
  try {
    const [r] = await c.query(sql, params);
    return r;
  } finally {
    await c.end();
  }
}

async function pickThreeRows(borough) {
  const rows = await runSql(
    1,
    `SELECT ${COLS} FROM rides WHERE pickup_borough = ? ORDER BY ride_id LIMIT 3`,
    [borough]
  );
  if (rows.length < 3) throw new Error(`Need at least 3 baseline rides for ${borough}`);
  return rows;
}

async function restoreRow(row, owner, other) {
  const cols = COLS.split(', ');
  const sql = `INSERT INTO rides (${COLS}) VALUES (${cols.map(() => '?').join(', ')})
               ON DUPLICATE KEY UPDATE ${cols.slice(1).map((c) => `${c} = VALUES(${c})`).join(', ')}`;
  for (const n of [1, owner]) {
    await runSql(n, sql, cols.map((c) => row[c]));
  }
  await runSql(other, 'DELETE FROM rides WHERE ride_id = ?', [row.ride_id]);
}

async function deleteEverywhere(rideId) {
  if (!rideId) return;
  for (const n of [1, 2, 3]) {
    await runSql(n, 'DELETE FROM rides WHERE ride_id = ?', [rideId]).catch(() => {});
  }
}

async function snapshot(rideId) {
  const s = {};
  for (const n of [1, 2, 3]) {
    try {
      const [r] = await runSql(n, `SELECT ${COLS} FROM rides WHERE ride_id = ?`, [rideId]);
      s[n] = r ? JSON.stringify(r) : null;
    } catch (e) {
      s[n] = `ERR:${e.code || e.message}`;
    }
  }
  return s;
}

const fareOf = (s) => {
  if (s === null) return 'DELETED';
  if (typeof s === 'string' && s.startsWith('ERR:')) return s;
  return Number(JSON.parse(s).fare_amount);
};

// ---------------------------------------------------------------- HTTP helpers
function post(appNode, urlPath, form = {}) {
  const t0 = Date.now();
  const body = new URLSearchParams(form).toString();
  return new Promise((resolve, reject) => {
    const req = http.request(APPS[appNode] + urlPath, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/x-www-form-urlencoded',
        'Content-Length': Buffer.byteLength(body),
      },
    }, (res) => {
      let raw = '';
      res.setEncoding('utf8');
      res.on('data', (d) => { raw += d; });
      res.on('end', () => {
        const loc = res.headers.location || '';
        const idMatch = loc.match(/\/rides\/(\d+)/);
        resolve({
          app: appNode,
          status: res.statusCode,
          ms: Date.now() - t0,
          rideId: idMatch ? +idMatch[1] : null,
          warn: new URL(loc, 'http://x').searchParams.get('warn'),
          body: raw,
        });
      });
    });
    req.setTimeout(30000, () => req.destroy(new Error('request timed out')));
    req.on('error', reject);
    req.end(body);
  });
}

function getHttp(appNode, urlPath) {
  const t0 = Date.now();
  return new Promise((resolve, reject) => {
    const req = http.get(APPS[appNode] + urlPath, (res) => {
      let raw = '';
      res.setEncoding('utf8');
      res.on('data', (d) => { raw += d; });
      res.on('end', () => resolve({ app: appNode, status: res.statusCode, ms: Date.now() - t0, body: raw }));
    });
    req.setTimeout(20000, () => req.destroy(new Error('request timed out')));
    req.on('error', reject);
  });
}

const httpInsert = (app, borough, fare) => post(app, '/rides', {
  pickup_datetime: '2025-07-01 10:15:00',
  pickup_borough: borough,
  pickup_zone: 'Recovery Test Zone',
  trip_distance: 4.2,
  fare_amount: fare,
  payment_type: 'Credit card',
});

const httpUpdate = (app, row, fare) => post(app, `/rides/${row.ride_id}`, {
  pickup_datetime: row.pickup_datetime,
  pickup_zone: row.pickup_zone,
  trip_distance: row.trip_distance,
  fare_amount: fare,
  payment_type: row.payment_type,
});

const httpDelete = (app, row) => post(app, `/rides/${row.ride_id}/delete`);

// ---------------------------------------------------------------- Fault Control
function askEnter(promptText) {
  const rl = readline.createInterface({ input: process.stdin, output: process.stdout });
  return new Promise((resolve) => rl.question(promptText, () => { rl.close(); resolve(); }));
}

async function setNodeFailure(nodeId, down) {
  if (FAULT_MODE === 'manual') {
    const cmd = down ? 'systemctl stop mysql' : 'systemctl start mysql';
    await askEnter(`\n  >>> [MANUAL FAULT] On Node ${nodeId}, run \`${cmd}\`, then press Enter... `);
    return;
  }
  if (FAULT_MODE === 'ssh') {
    const sshTarget = process.env[`NODE${nodeId}_SSH`];
    if (!sshTarget) throw new Error(`Set NODE${nodeId}_SSH (e.g. root@10.20.200.79) for FAULT_MODE=ssh`);
    const cmd = down ? 'systemctl stop mysql' : 'systemctl start mysql';
    execSync(`ssh ${sshTarget} "${cmd}"`, { stdio: 'inherit' });
    return;
  }
  // Default: cluster-wide simulated node outage across all 3 deployed Express apps
  const rs = await Promise.all([1, 2, 3].map((app) =>
    post(app, '/status/node-state?json=1', { node: nodeId, down: down ? '1' : '0', localOnly: '1' })
  ));
  if (rs.some((r) => r.status !== 200)) {
    throw new Error(`Failed setting simulated node state on all apps: ${JSON.stringify(rs)}`);
  }
}

async function getPendingForRides(sourceNode, targetNode, rideIds) {
  const placeholders = rideIds.map(() => '?').join(', ');
  return runSql(
    sourceNode,
    `SELECT log_id, op, ride_id, status, attempts, created_at, applied_at
     FROM replication_log
     WHERE source_node = ? AND target_node = ? AND ride_id IN (${placeholders})
     ORDER BY log_id ASC`,
    [sourceNode, targetNode, ...rideIds]
  );
}

async function waitForAutonomousRecovery(sourceNode, targetNode, rideIds, minLogId) {
  const start = Date.now();
  while (Date.now() - start < RECOVERY_WAIT_TIMEOUT_MS) {
    const rows = await getPendingForRides(sourceNode, targetNode, rideIds);
    const relevant = rows.filter((r) => r.log_id >= minLogId);
    if (relevant.length > 0 && relevant.every((r) => r.status === 'APPLIED')) {
      return { recovered: true, waitMs: Date.now() - start, logs: relevant };
    }
    await sleep(400);
  }
  // Fallback manual trigger if RECOVERY_INTERVAL_MS on server was configured > timeout
  await post(sourceNode, '/status/recover?json=1').catch(() => {});
  await sleep(300);
  const rows = await getPendingForRides(sourceNode, targetNode, rideIds);
  const relevant = rows.filter((r) => r.log_id >= minLogId);
  return {
    recovered: relevant.length > 0 && relevant.every((r) => r.status === 'APPLIED'),
    waitMs: Date.now() - start,
    logs: relevant,
  };
}

// ---------------------------------------------------------------- Scenarios
// Runs a paired Failure + Recovery lifecycle and returns separate results for:
//   - failureCaseNo  (Case #1 when Central fails; Case #3 when Fragment fails)
//   - recoveryCaseNo (Case #2 when Central recovers; Case #4 when Fragment recovers)
async function runLifecycle({ failureCaseNo, recoveryCaseNo, variantName, borough, failedNode, activeApp }) {
  const owner = borough === 'Manhattan' ? 2 : 3;
  const other = owner === 2 ? 3 : 2;
  const [rowUpd, rowDel, rowConcurrent] = await pickThreeRows(borough);

  await restoreRow(rowUpd, owner, other);
  await restoreRow(rowDel, owner, other);
  await restoreRow(rowConcurrent, owner, other);

  // Record max existing log_id on source node so we inspect only logs from this run.
  await runSql(activeApp, 'SELECT 1');
  let minLogId = 0;
  try {
    const [mx] = await runSql(activeApp, 'SELECT COALESCE(MAX(log_id), 0) AS m FROM replication_log');
    minLogId = Number(mx.m) + 1;
  } catch (_) { minLogId = 1; }

  let insertedId = null;
  try {
    // ---------------- PHASE A: FAILURE & QUEUEING (Case #1 or Case #3) ----------------
    const tFail = Date.now();
    await setNodeFailure(failedNode, true);

    // Execute concurrent INSERT + UPDATE + DELETE + READS while failedNode is down
    const [updRes, insRes, delRes, searchRes, detailRes] = await Promise.all([
      httpUpdate(activeApp, rowUpd, 888.88),
      httpInsert(activeApp, borough, 66.66),
      httpDelete(activeApp, rowDel),
      getHttp(activeApp, `/rides?borough=${encodeURIComponent(borough)}`),
      getHttp(activeApp, `/rides/${rowUpd.ride_id}`),
    ]);
    insertedId = insRes.rideId;
    const trackedIds = [rowUpd.ride_id, rowDel.ride_id, insertedId].filter(Boolean);

    const queuedLogs = await getPendingForRides(activeApp, failedNode, trackedIds);
    const runQueued = queuedLogs.filter((l) => l.log_id >= minLogId);

    const writesOk = updRes.status === 302 && insRes.status === 302 && delRes.status === 302 && insertedId !== null;
    const readsShielded = searchRes.status === 200 && detailRes.status === 200;
    const allQueuedPending = runQueued.length === 3 && runQueued.every((l) => l.status === 'PENDING');
    const caseFailOk = writesOk && readsShielded && allQueuedPending;

    const failRecord = {
      case: failureCaseNo,
      variant: variantName,
      consistent: caseFailOk,
      totalMs: Date.now() - tFail,
      detail: `writes=${updRes.status}/${insRes.status}/${delRes.status} | reads=${searchRes.status}/${detailRes.status} | queued=${runQueued.length} PENDING (${runQueued.map((l) => `${l.op}:#${l.log_id}`).join(',')})`,
    };

    // ---------------- PHASE B: RECOVERY & CONCURRENT LOAD (Case #2 or Case #4) ----------------
    const tRec = Date.now();
    await setNodeFailure(failedNode, false);

    // Run concurrent live update + reads WHILE the background worker replays missed writes
    const [recInfo, liveUpdRes, liveReadRes] = await Promise.all([
      waitForAutonomousRecovery(activeApp, failedNode, trackedIds, minLogId),
      httpUpdate(activeApp, rowConcurrent, 444.44),
      getHttp(1, '/reports'),
    ]);
    await sleep(300);

    const snapUpd = await snapshot(rowUpd.ride_id);
    const snapIns = insertedId ? await snapshot(insertedId) : { 1: null, 2: null, 3: null };
    const snapDel = await snapshot(rowDel.ride_id);
    const snapConc = await snapshot(rowConcurrent.ride_id);

    const updConsistent = snapUpd[1] === snapUpd[owner] && fareOf(snapUpd[1]) === 888.88 && snapUpd[other] === null;
    const insConsistent = insertedId !== null && snapIns[1] === snapIns[owner] && fareOf(snapIns[1]) === 66.66 && snapIns[other] === null;
    const delConsistent = snapDel[1] === null && snapDel[owner] === null && snapDel[other] === null;
    const concConsistent = snapConc[1] === snapConc[owner] && fareOf(snapConc[1]) === 444.44 && snapConc[other] === null;

    const caseRecOk = recInfo.recovered
      && liveUpdRes.status === 302
      && liveReadRes.status === 200
      && updConsistent && insConsistent && delConsistent && concConsistent;

    const recRecord = {
      case: recoveryCaseNo,
      variant: variantName,
      consistent: caseRecOk,
      totalMs: Date.now() - tRec,
      detail: `replayed=${recInfo.logs.length} APPLIED in ${recInfo.waitMs}ms | upd=${fareOf(snapUpd[1])}/${fareOf(snapUpd[owner])} | ins=${fareOf(snapIns[1])}/${fareOf(snapIns[owner])} | del=${fareOf(snapDel[1])}/${fareOf(snapDel[owner])} | liveUpd=${fareOf(snapConc[1])}`,
    };

    return [failRecord, recRecord];
  } finally {
    if (FAULT_MODE === 'sim') {
      await setNodeFailure(failedNode, false).catch(() => {});
    }
    await deleteEverywhere(insertedId);
    await restoreRow(rowUpd, owner, other).catch(() => {});
    await restoreRow(rowDel, owner, other).catch(() => {});
    await restoreRow(rowConcurrent, owner, other).catch(() => {});
  }
}

const LIFECYCLES = [
  {
    group: [1, 2],
    failureCaseNo: 1,
    recoveryCaseNo: 2,
    variantName: 'Node 2 (Manhattan) -> Node 1 (Central)',
    borough: 'Manhattan',
    failedNode: 1,
    activeApp: 2,
  },
  {
    group: [1, 2],
    failureCaseNo: 1,
    recoveryCaseNo: 2,
    variantName: 'Node 3 (Brooklyn) -> Node 1 (Central)',
    borough: 'Brooklyn',
    failedNode: 1,
    activeApp: 3,
  },
  {
    group: [3, 4],
    failureCaseNo: 3,
    recoveryCaseNo: 4,
    variantName: 'Node 1 (Central) -> Node 2 (Manhattan)',
    borough: 'Manhattan',
    failedNode: 2,
    activeApp: 1,
  },
  {
    group: [3, 4],
    failureCaseNo: 3,
    recoveryCaseNo: 4,
    variantName: 'Node 1 (Central) -> Node 3 (Brooklyn)',
    borough: 'Brooklyn',
    failedNode: 3,
    activeApp: 1,
  },
];

// ---------------------------------------------------------------- main
(async () => {
  const [which = 'all'] = process.argv.slice(2);
  const selected = which === 'all'
    ? LIFECYCLES
    : LIFECYCLES.filter((l) => l.group.includes(+which));

  if (!selected.length) {
    throw new Error(`Unknown case argument "${which}". Use: all, 1, 2, 3, or 4.`);
  }

  console.log(`Running Step 4 Global Failure & Recovery harness (mode=${FAULT_MODE}, runs=${RUNS})`);
  const out = path.join(__dirname, 'recovery_results.jsonl');
  const records = [];

  for (const spec of selected) {
    for (let runNo = 1; runNo <= RUNS; runNo++) {
      await sleep(300);
      try {
        const pairResults = await runLifecycle(spec);
        for (const r of pairResults) {
          const rec = {
            case: r.case,
            variant: r.variant,
            faultMode: FAULT_MODE,
            run: runNo,
            consistent: r.consistent,
            totalMs: r.totalMs,
            detail: r.detail,
          };
          records.push(rec);
          fs.appendFileSync(out, JSON.stringify(rec) + '\n');
          console.log(`[Case #${rec.case}] ${rec.variant} | run ${runNo} | ${rec.consistent ? 'PASS' : 'FAIL'} (${rec.totalMs}ms) | ${rec.detail}`);
        }
      } catch (err) {
        const rec = {
          case: `${spec.failureCaseNo}/${spec.recoveryCaseNo}`,
          variant: spec.variantName,
          faultMode: FAULT_MODE,
          run: runNo,
          consistent: false,
          totalMs: 0,
          detail: 'ERROR ' + err.message,
        };
        records.push(rec);
        fs.appendFileSync(out, JSON.stringify(rec) + '\n');
        console.error(`[Case #${rec.case}] ${rec.variant} | run ${runNo} | FAIL | ${rec.detail}`);
      }
    }
  }

  console.table(records.map(({ case: c, variant, faultMode, run, consistent, totalMs }) =>
    ({ case: c, variant, faultMode, run, pass: consistent, totalMs })));
  console.log('Raw results appended to', out);
})().catch((e) => {
  console.error(e);
  process.exit(1);
});
