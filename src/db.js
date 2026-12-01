// Database access layer: one connection pool per node.
// Every other file talks to MySQL only through query() and withTransaction().
const mysql = require('mysql2');
const config = require('./config');

let isolationLevel = config.DEFAULT_ISOLATION;

// Every (app node -> target node) pair gets a distinct offset (1..9) with step 10,
// so generated IDs never collide even when failing over to a secondary node.
const ID_OFFSETS = {
  '1-1': 1, '2-2': 2, '2-1': 3, '3-3': 4, '3-1': 5,
  '1-2': 6, '1-3': 7, '2-3': 8, '3-2': 9,
};
function idOffset(appNode, targetNode) {
  return ID_OFFSETS[`${appNode}-${targetNode}`] || 1;
}

// Optional fault-injection switch per node (used by /status, /simulate, and test/recovery.js).
// Real MySQL/VM outages trigger the exact same DOWN_CODES path below.
const simulatedDown = new Set();
function makeSimulatedDownError(nodeId) {
  const err = new Error(`connect ECONNREFUSED (Node ${nodeId} simulated offline)`);
  err.code = 'ECONNREFUSED';
  return err;
}
function setNodeSimulatedDown(nodeId, down) {
  const id = +nodeId;
  if (![1, 2, 3].includes(id)) throw new Error('Invalid node id');
  if (down) simulatedDown.add(id);
  else simulatedDown.delete(id);
}
function isNodeSimulatedDown(nodeId) {
  return simulatedDown.has(+nodeId);
}
function getSimulatedDownNodes() {
  return Array.from(simulatedDown).sort();
}

const pools = {};
for (const id of [1, 2, 3]) {
  const n = config.nodes[id];
  const pool = mysql.createPool({
    host: n.host,
    port: n.port,
    database: n.database,
    user: config.DB_USER,
    password: config.DB_PASS,
    connectionLimit: 10,
    connectTimeout: 3000,   // fail fast when a node is down
    dateStrings: true,      // keep DATETIME as 'YYYY-MM-DD HH:MM:SS' text
  });

  // New rows get globally unique IDs. Each (app node -> target node) pair
  // gets its own offset with a step of 10, so two pairs can never generate the same ID.
  pool.on('connection', (conn) => {
    conn.query('SET SESSION auto_increment_increment = 10, auto_increment_offset = ?', [idOffset(config.NODE_ID, id)]);
  });

  pools[id] = pool.promise();
}

// Errors that mean "this node is unreachable", as opposed to a bad query.
const DOWN_CODES = new Set([
  'ECONNREFUSED', 'ETIMEDOUT', 'EHOSTUNREACH', 'ENOTFOUND', 'ECONNRESET',
  'PROTOCOL_CONNECTION_LOST', 'ER_CON_COUNT_ERROR', 'ER_SERVER_SHUTDOWN',
]);
function isNodeDown(err) {
  return err && (DOWN_CODES.has(err.code) || err.fatal === true);
}

// Run one statement on one node. Returns the rows (or the result header for writes).
async function query(nodeId, sql, params = []) {
  if (simulatedDown.has(+nodeId)) throw makeSimulatedDownError(nodeId);
  const [rows] = await pools[nodeId].query(sql, params);
  return rows;
}

// Run fn(conn) inside a transaction on one node, using the current isolation level.
// Commits if fn finishes, rolls back if it throws.
async function withTransaction(nodeId, fn) {
  if (simulatedDown.has(+nodeId)) throw makeSimulatedDownError(nodeId);
  const conn = await pools[nodeId].getConnection();
  try {
    await conn.query(`SET TRANSACTION ISOLATION LEVEL ${isolationLevel}`);
    await conn.beginTransaction();
    const result = await fn(conn);
    await conn.commit();
    return result;
  } catch (err) {
    try { await conn.rollback(); } catch (_) { /* connection may already be gone */ }
    throw err;
  } finally {
    conn.release();
  }
}

// Quick health check used by the Status page, recovery worker, and read fallbacks.
async function ping(nodeId) {
  if (simulatedDown.has(+nodeId)) return false;
  try {
    await pools[nodeId].query('SELECT 1');
    return true;
  } catch (err) {
    return false;
  }
}

function getIsolationLevel() { return isolationLevel; }
function setIsolationLevel(level) {
  if (!config.ISOLATION_LEVELS.includes(level)) throw new Error('Invalid isolation level');
  isolationLevel = level;
}

// Lock manager: named locks live on Node 1, held on a dedicated connection.
const n1 = config.nodes[1];
const lockPool = mysql.createPool({
  host: n1.host, port: n1.port, database: n1.database,
  user: config.DB_USER, password: config.DB_PASS,
  connectionLimit: 20, connectTimeout: 3000,
}).promise();

// Serializes all writers of one ride across all 3 app nodes.
// If Node 1 (the lock manager) is unreachable, run without the lock so
// writes on Node 2/3 stay available; replication will queue for recovery.
async function withGlobalLock(rideId, fn, timeoutSec = 10) {
  if (simulatedDown.has(1)) {
    console.warn(`[lock] Node 1 simulated unreachable, running ride ${rideId} write without global lock`);
    return fn();
  }
  const name = `ride:${rideId}`;
  let conn;
  try {
    conn = await lockPool.getConnection();
    const [[r]] = await conn.query('SELECT GET_LOCK(?, ?) AS ok', [name, timeoutSec]);
    if (r.ok !== 1) throw new Error(`Ride ${rideId} is being modified by another transaction (lock timeout)`);
  } catch (err) {
    if (conn) conn.release();
    if (!isNodeDown(err)) throw err;
    console.warn(`[lock] Node 1 unreachable, running ride ${rideId} write without global lock`);
    return fn();
  }
  try {
    return await fn();
  } finally {
    await conn.query('SELECT RELEASE_LOCK(?)', [name]).catch(() => {});
    conn.release();
  }
}

module.exports = {
  query,
  withTransaction,
  ping,
  isNodeDown,
  getIsolationLevel,
  setIsolationLevel,
  withGlobalLock,
  setNodeSimulatedDown,
  isNodeSimulatedDown,
  getSimulatedDownNodes,
};
