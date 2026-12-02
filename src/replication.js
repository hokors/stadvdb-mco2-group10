// ============================================================================
// REPLICATION + RECOVERY ENGINE  (owned by Members 2 and 3)
// ============================================================================
// rides.js calls afterWrite() right after a write COMMITS on its target node
// (while update/delete callers still hold the global row lock).
//
// Member 2 (replication / concurrency): apply the same change to `replicaNode`
//   using idempotent full-row upsert / delete so Node 1 and the fragment node
//   stay consistent.
// Member 3 (failure & recovery): if `replicaNode` is unreachable, record the
//   missed operation durably in `sourceNode`'s `replication_log` table (shielding
//   the user from the failure) and automatically replay pending entries in order
//   when `replicaNode` comes back online.
// ============================================================================

const config = require('./config');
const db = require('./db');

const COLS = [
  'ride_id', 'pickup_datetime', 'pickup_borough', 'pickup_zone',
  'trip_distance', 'fare_amount', 'payment_type',
];

const RECOVERY_INTERVAL_MS = +process.env.RECOVERY_INTERVAL_MS || 3000;
const MAX_ATTEMPTS = 5;

const CREATE_LOG_TABLE_SQL = `
CREATE TABLE IF NOT EXISTS replication_log (
  log_id        BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
  op            ENUM('insert', 'update', 'delete') NOT NULL,
  ride_id       INT NOT NULL,
  payload       JSON NOT NULL,
  source_node   TINYINT NOT NULL,
  target_node   TINYINT NOT NULL,
  status        ENUM('PENDING', 'APPLIED', 'FAILED') NOT NULL DEFAULT 'PENDING',
  attempts      INT NOT NULL DEFAULT 0,
  last_error    VARCHAR(255) DEFAULT NULL,
  created_at    DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  applied_at    DATETIME(3) DEFAULT NULL,
  INDEX idx_recovery_pending (source_node, target_node, status, log_id),
  INDEX idx_recovery_ride (ride_id, status)
)`;

const initializedNodes = new Set();
const replayingPairs = new Set();
let recoveryTimer = null;

async function ensureLogTable(nodeId) {
  if (initializedNodes.has(+nodeId)) return;
  await db.query(nodeId, CREATE_LOG_TABLE_SQL);
  initializedNodes.add(+nodeId);
}

// Idempotent replica write:
//   insert / update -> upsert of the full row (never deltas)
//   delete          -> delete by id; deleting a missing row is a success
async function applyToNode(targetNode, op, ride) {
  await db.withTransaction(targetNode, async (conn) => {
    if (op === 'delete') {
      await conn.query('DELETE FROM rides WHERE ride_id = ?', [ride.ride_id]);
      return;
    }
    const updates = COLS.filter((c) => c !== 'ride_id').map((c) => `${c} = VALUES(${c})`).join(', ');
    await conn.query(
      `INSERT INTO rides (${COLS.join(', ')}) VALUES (${COLS.map(() => '?').join(', ')})
       ON DUPLICATE KEY UPDATE ${updates}`,
      COLS.map((c) => ride[c])
    );
  });
}

async function recordPendingLog({ op, ride, sourceNode, replicaNode, errorMsg }) {
  await ensureLogTable(sourceNode);
  const res = await db.query(
    sourceNode,
    `INSERT INTO replication_log (op, ride_id, payload, source_node, target_node, status, last_error)
     VALUES (?, ?, ?, ?, ?, 'PENDING', ?)`,
    [op, ride.ride_id, JSON.stringify(ride), sourceNode, replicaNode, String(errorMsg || '').slice(0, 250)]
  );
  console.warn(`[recovery] Node ${replicaNode} unreachable; queued ${op} ride ${ride.ride_id} on Node ${sourceNode} (log_id=${res.insertId})`);
  return res.insertId;
}

// Note: Do NOT call db.withGlobalLock() inside afterWrite() because updateRide()
// and deleteRide() in rides.js already hold the session lock on lockPool.
async function afterWrite({ op, ride, sourceNode, replicaNode }) {
  try {
    await applyToNode(replicaNode, op, ride);
    console.log(`[replication] ${op} ride ${ride.ride_id}: node ${sourceNode} -> node ${replicaNode}`);

    // If older PENDING logs existed for this exact ride on (sourceNode -> replicaNode),
    // mark them applied since we just wrote the latest full state under the caller's lock.
    ensureLogTable(sourceNode)
      .then(() => db.query(
        sourceNode,
        `UPDATE replication_log
         SET status = 'APPLIED', applied_at = CURRENT_TIMESTAMP(3), last_error = NULL
         WHERE source_node = ? AND target_node = ? AND ride_id = ? AND status = 'PENDING'`,
        [sourceNode, replicaNode, ride.ride_id]
      ))
      .catch(() => {});

    // Non-blocking check in case replicaNode just came back online and has other rides waiting.
    replayPair(sourceNode, replicaNode).catch(() => {});
    return { replicated: true, queued: false };
  } catch (err) {
    if (!db.isNodeDown(err)) throw err;
    const logId = await recordPendingLog({
      op,
      ride,
      sourceNode,
      replicaNode,
      errorMsg: err.code || err.message,
    });
    return { replicated: false, queued: true, logId };
  }
}

// Replays all PENDING entries from sourceNode -> targetNode in FIFO (log_id ASC) order.
// Acquires withGlobalLock(ride_id) and reconciles from sourceNode's current committed row
// so concurrent live transactions during recovery can never be overwritten by a stale log.
async function replayPair(sourceNode, targetNode) {
  const key = `${sourceNode}->${targetNode}`;
  if (replayingPairs.has(key)) return { replayed: 0, skipped: true };
  replayingPairs.add(key);

  let replayed = 0;
  try {
    if (!(await db.ping(sourceNode)) || !(await db.ping(targetNode))) {
      return { replayed: 0 };
    }
    await ensureLogTable(sourceNode);

    while (true) {
      const pending = await db.query(
        sourceNode,
        `SELECT log_id, op, ride_id, payload, source_node, target_node, attempts
         FROM replication_log
         WHERE source_node = ? AND target_node = ? AND status = 'PENDING'
         ORDER BY log_id ASC
         LIMIT 100`,
        [sourceNode, targetNode]
      );
      if (!pending.length) break;

      let abortedByDown = false;
      for (const entry of pending) {
        try {
          await db.withGlobalLock(entry.ride_id, async () => {
            // Re-check status inside the lock in case a concurrent live write already superseded it.
            const [stillPending] = await db.query(
              sourceNode,
              `SELECT status FROM replication_log WHERE log_id = ?`,
              [entry.log_id]
            );
            if (!stillPending || stillPending.status !== 'PENDING') return;

            const [currentRow] = await db.query(
              sourceNode,
              `SELECT ${COLS.join(', ')} FROM rides WHERE ride_id = ?`,
              [entry.ride_id]
            );

            if (currentRow) {
              await applyToNode(targetNode, 'update', currentRow);
            } else {
              await applyToNode(targetNode, 'delete', { ride_id: entry.ride_id });
            }

            await db.query(
              sourceNode,
              `UPDATE replication_log
               SET status = 'APPLIED', attempts = attempts + 1, applied_at = CURRENT_TIMESTAMP(3), last_error = NULL
               WHERE log_id = ? AND status = 'PENDING'`,
              [entry.log_id]
            );
          });
          replayed++;
          console.log(`[recovery] Replayed log #${entry.log_id} (${entry.op} ride ${entry.ride_id}): node ${sourceNode} -> node ${targetNode}`);
        } catch (err) {
          const nextAttempts = (entry.attempts || 0) + 1;
          const nextStatus = (!db.isNodeDown(err) && nextAttempts >= MAX_ATTEMPTS) ? 'FAILED' : 'PENDING';
          await db.query(
            sourceNode,
            `UPDATE replication_log SET attempts = ?, status = ?, last_error = ? WHERE log_id = ?`,
            [nextAttempts, nextStatus, String(err.code || err.message).slice(0, 250), entry.log_id]
          ).catch(() => {});

          if (db.isNodeDown(err)) {
            abortedByDown = true;
            break;
          }
        }
      }
      if (abortedByDown) break;
    }
    return { replayed };
  } finally {
    replayingPairs.delete(key);
  }
}

// Runs a recovery pass. By default each app instance polls its own local DB (`config.NODE_ID`);
// passing `{ allNodes: true }` (used by manual trigger / simulator / local single-app dev)
// checks all reachable source nodes [1, 2, 3].
async function runRecoveryPass({ allNodes = false } = {}) {
  const sources = allNodes ? [1, 2, 3] : [config.NODE_ID];
  let totalReplayed = 0;

  for (const src of sources) {
    try {
      if (!(await db.ping(src))) continue;
      await ensureLogTable(src);
      const targets = await db.query(
        src,
        `SELECT DISTINCT target_node FROM replication_log WHERE source_node = ? AND status = 'PENDING'`,
        [src]
      );
      for (const { target_node: tgt } of targets) {
        const { replayed } = await replayPair(src, tgt);
        totalReplayed += replayed;
      }
    } catch (err) {
      if (!db.isNodeDown(err)) {
        console.error(`[recovery] Pass error on Node ${src}:`, err.message);
      }
    }
  }
  return { replayed: totalReplayed };
}

async function getRecoveryStatus(limit = 25) {
  const pendingByPair = [];
  const logs = [];
  let totalPending = 0;

  for (const nodeId of [1, 2, 3]) {
    try {
      if (!(await db.ping(nodeId))) continue;
      await ensureLogTable(nodeId);

      const counts = await db.query(
        nodeId,
        `SELECT source_node, target_node, COUNT(*) AS n
         FROM replication_log
         WHERE status = 'PENDING'
         GROUP BY source_node, target_node`
      );
      for (const c of counts) {
        const count = Number(c.n);
        totalPending += count;
        pendingByPair.push({ sourceNode: c.source_node, targetNode: c.target_node, count });
      }

      const recent = await db.query(
        nodeId,
        `SELECT log_id, op, ride_id, payload, source_node, target_node, status,
                attempts, last_error, created_at, applied_at
         FROM replication_log
         ORDER BY log_id DESC
         LIMIT ?`,
        [limit]
      );
      for (const r of recent) {
        logs.push({
          ...r,
          loggedOnNode: nodeId,
          payload: typeof r.payload === 'string' ? JSON.parse(r.payload) : r.payload,
        });
      }
    } catch (err) {
      if (!db.isNodeDown(err)) {
        console.error(`[recovery] Status query failed on Node ${nodeId}:`, err.message);
      }
    }
  }

  logs.sort((a, b) => String(b.created_at).localeCompare(String(a.created_at)) || (b.log_id - a.log_id));
  return {
    totalPending,
    pendingByPair,
    logs: logs.slice(0, limit),
  };
}

function startRecoveryWorker(intervalMs = RECOVERY_INTERVAL_MS) {
  if (recoveryTimer) return recoveryTimer;
  ensureLogTable(config.NODE_ID)
    .then(() => runRecoveryPass({ allNodes: false }))
    .catch(() => {});

  recoveryTimer = setInterval(() => {
    runRecoveryPass({ allNodes: false }).catch(() => {});
  }, intervalMs);
  if (recoveryTimer.unref) recoveryTimer.unref();
  console.log(`[recovery] Background worker active on Node ${config.NODE_ID} (poll every ${intervalMs} ms)`);
  return recoveryTimer;
}

module.exports = {
  afterWrite,
  applyToNode,
  replayPair,
  runRecoveryPass,
  getRecoveryStatus,
  startRecoveryWorker,
  ensureLogTable,
};
