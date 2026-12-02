// All operations on the `rides` table. Pages use these functions only,
// so the user never has to know which node the data came from.
const db = require('./db');
const { fragmentNode, writeTarget, replicaOf } = require('./router');
const replication = require('./replication');

const PAYMENT_TYPES = ['Credit card', 'Cash', 'No charge', 'Dispute', 'Unknown', 'Unknown / Unspecified', 'Voided trip'];
const COLUMNS = 'ride_id, pickup_datetime, pickup_borough, pickup_zone, trip_distance, fare_amount, payment_type';

// concurrency experiment switches (set in .env)
const USE_LOCK = process.env.USE_GLOBAL_LOCK !== 'false';   // false = show the anomaly without the lock
const withLock = (id, fn) => (USE_LOCK ? db.withGlobalLock(+id, fn) : fn());
// Holds the transaction open so overlaps are deterministic in tests.
const testDelay = async () => {
  const ms = +process.env.TEST_DELAY_MS || 0;
  if (ms) await new Promise((r) => setTimeout(r, ms));
};

// ---------------------------------------------------------------------------
// Reads: try the primary node(s); if one is down, fall back to other node(s)
// that together hold the same data. Returns { results, source } where
// results has one entry per node that answered.
// ---------------------------------------------------------------------------
async function readWithFallback(primary, fallback, run) {
  try {
    const results = [];
    for (const id of primary) results.push(await run(id));
    return { results, source: primary };
  } catch (err) {
    if (!db.isNodeDown(err) || !fallback) throw err;
    const results = [];
    for (const id of fallback) results.push(await run(id));
    return { results, source: fallback };
  }
}

// Build a WHERE clause from the search form.
function buildWhere(f) {
  const where = [];
  const params = [];
  if (f.ride_id) { where.push('ride_id = ?'); params.push(+f.ride_id); }
  if (f.borough) { where.push('pickup_borough = ?'); params.push(f.borough); }
  if (f.zone) { where.push('pickup_zone LIKE ?'); params.push(`%${f.zone}%`); }
  if (f.payment_type) { where.push('payment_type = ?'); params.push(f.payment_type); }
  if (f.date_from) { where.push('pickup_datetime >= ?'); params.push(`${f.date_from} 00:00:00`); }
  if (f.date_to) { where.push('pickup_datetime <= ?'); params.push(`${f.date_to} 23:59:59`); }
  return { sql: where.length ? `WHERE ${where.join(' AND ')}` : '', params };
}

// Search with paging. If a borough is chosen, read from its fragment node
// (falling back to Node 1). Otherwise read from Node 1 (falling back to Nodes 2 + 3).
async function search(filters, page = 1, pageSize = 50) {
  const { sql, params } = buildWhere(filters);
  const offset = (page - 1) * pageSize;
  const [primary, fallback] = filters.borough
    ? [[fragmentNode(filters.borough)], [1]]
    : [[1], [2, 3]];

  const { results, source } = await readWithFallback(primary, fallback, async (id) => {
    const rows = await db.query(id,
      `SELECT ${COLUMNS} FROM rides ${sql} ORDER BY pickup_datetime DESC, ride_id DESC LIMIT ?`,
      [...params, offset + pageSize]);
    const [{ n }] = await db.query(id, `SELECT COUNT(*) AS n FROM rides ${sql}`, params);
    return { rows, n };
  });

  // Merge (only matters when two fragments answered), then cut out this page.
  const rows = results.flatMap((r) => r.rows)
    .sort((a, b) => (b.pickup_datetime.localeCompare(a.pickup_datetime)) || (b.ride_id - a.ride_id))
    .slice(offset, offset + pageSize);
  const total = results.reduce((sum, r) => sum + r.n, 0);
  return { rows, total, source };
}

// One ride by id (we don't know its borough yet, so ask Node 1, else both fragments).
// If Node 1 is up but doesn't have it (e.g. a change not replicated yet), also check the fragments.
async function getRide(id) {
  const sql = `SELECT ${COLUMNS} FROM rides WHERE ride_id = ?`;
  let { results, source } = await readWithFallback([1], [2, 3], (nodeId) => db.query(nodeId, sql, [+id]));
  let ride = results.flat()[0] || null;
  if (!ride && source.length === 1) {
    for (const nodeId of [2, 3]) {
      try {
        ride = (await db.query(nodeId, sql, [+id]))[0] || null;
      } catch (err) {
        if (!db.isNodeDown(err)) throw err;
      }
      if (ride) { source = [nodeId]; break; }
    }
  }
  return { ride, source };
}

// Distinct zones per borough (for the form's suggestion list).
async function listZones() {
  const { results } = await readWithFallback([1], [2, 3], (nodeId) =>
    db.query(nodeId, 'SELECT DISTINCT pickup_borough, pickup_zone FROM rides ORDER BY pickup_zone'));
  return results.flat();
}

// ---------------------------------------------------------------------------
// Reports: aggregated with SUM and COUNT so results from two fragments can be
// added together if Node 1 is down.
// ---------------------------------------------------------------------------
async function reports() {
  const groups = {
    byBorough: 'pickup_borough',
    byPayment: 'payment_type',
    byMonth: "DATE_FORMAT(pickup_datetime, '%Y-%m')",
  };
  const out = {};
  let source;
  for (const [name, expr] of Object.entries(groups)) {
    const r = await readWithFallback([1], [2, 3], (nodeId) => db.query(nodeId,
      `SELECT ${expr} AS label, COUNT(*) AS rides, SUM(fare_amount) AS total_fare,
              SUM(trip_distance) AS total_distance
       FROM rides GROUP BY label ORDER BY label`));
    source = r.source;
    const merged = {};
    for (const row of r.results.flat()) {
      const m = merged[row.label] || (merged[row.label] = { label: row.label, rides: 0, total_fare: 0, total_distance: 0 });
      m.rides += Number(row.rides);
      m.total_fare += Number(row.total_fare);
      m.total_distance += Number(row.total_distance);
    }
    out[name] = Object.values(merged)
      .sort((a, b) => String(a.label).localeCompare(String(b.label)))
      .map((m) => ({ ...m, avg_fare: m.rides ? m.total_fare / m.rides : 0, avg_distance: m.rides ? m.total_distance / m.rides : 0 }));
  }
  return { ...out, source };
}

// ---------------------------------------------------------------------------
// Writes: run on the primary target node in a transaction (falling back to the
// row's other copy if the primary target is down), then hand off to the
// replication + recovery hook so the replica stays or becomes consistent.
// ---------------------------------------------------------------------------
async function writeWithFallback(borough, fn) {
  const primary = writeTarget(borough);
  try {
    const res = await db.withTransaction(primary, fn);
    return { res, target: primary };
  } catch (err) {
    if (!db.isNodeDown(err)) throw err;
    const secondary = replicaOf(primary, borough);
    console.warn(`[rides] Primary target Node ${primary} unreachable; failing over write to Node ${secondary}`);
    const res = await db.withTransaction(secondary, fn);
    return { res, target: secondary };
  }
}

async function replicate(op, ride, sourceNode) {
  try {
    await replication.afterWrite({ op, ride, sourceNode, replicaNode: replicaOf(sourceNode, ride.pickup_borough) });
    return null;
  } catch (err) {
    console.error(`[replication] FAILED ${op} ride ${ride.ride_id} from node ${sourceNode}:`, err.message);
    return `Saved on Node ${sourceNode}, but replication failed: ${err.message}`;
  }
}

async function insertRide(data) {
  const { res: rideId, target } = await writeWithFallback(data.pickup_borough, async (conn) => {
    const [res] = await conn.query(
      `INSERT INTO rides (pickup_datetime, pickup_borough, pickup_zone, trip_distance, fare_amount, payment_type)
       VALUES (?, ?, ?, ?, ?, ?)`,
      [data.pickup_datetime, data.pickup_borough, data.pickup_zone, data.trip_distance, data.fare_amount, data.payment_type]);
    return res.insertId;
  });
  const ride = { ride_id: rideId, ...data };
  const warning = await replicate('insert', ride, target);
  return { ride, node: target, warning };
}

// Borough is the fragmentation key, so it cannot be edited (that would move the row between nodes).
async function updateRide(id, data) {
  return withLock(id, async () => {
    const { ride: current } = await getRide(id);
    if (!current) return null;
    const { res: updated, target } = await writeWithFallback(current.pickup_borough, async (conn) => {
      const [res] = await conn.query(
        `UPDATE rides SET pickup_datetime = ?, pickup_zone = ?, trip_distance = ?, fare_amount = ?, payment_type = ?
         WHERE ride_id = ?`,
        [data.pickup_datetime, data.pickup_zone, data.trip_distance, data.fare_amount, data.payment_type, +id]);
      await testDelay();
      return res.affectedRows > 0;
    });
    if (!updated) return null;
    const ride = { ...current, ...data, pickup_borough: current.pickup_borough, ride_id: +id };
    const warning = await replicate('update', ride, target);   // still inside the lock
    return { ride, node: target, warning };
  });
}

async function deleteRide(id) {
  return withLock(id, async () => {
    const { ride: current } = await getRide(id);
    if (!current) return null;
    const { res: deleted, target } = await writeWithFallback(current.pickup_borough, async (conn) => {
      const [res] = await conn.query('DELETE FROM rides WHERE ride_id = ?', [+id]);
      await testDelay();
      return res.affectedRows > 0;
    });
    if (!deleted) return null;
    const warning = await replicate('delete', current, target);
    return { ride: current, node: target, warning };
  });
}

module.exports = { PAYMENT_TYPES, search, getRide, listZones, reports, insertRide, updateRide, deleteRide };
