// ============================================================================
// REPLICATION + RECOVERY HOOK  (owned by Members 2 and 3)
// ============================================================================
// rides.js calls afterWrite() right after a write COMMITS on its target node.
// Right now it does nothing, so the copies on the other node will go stale.
//
// Member 2 (replication / concurrency): apply the same change to `replicaNode`
//   so Node 1 and the fragment node stay consistent.
// Member 3 (recovery): if `replicaNode` is down, the change must not be lost:
//   log it somewhere durable and replay it when that node comes back.
//
// Arguments:
//   op          'insert' | 'update' | 'delete'
//   ride        full row after the change (for delete: the row that was deleted)
//   sourceNode  node where the write was committed
//   replicaNode node that still needs the change
//
// Return value is ignored. If this throws, the user's write is still kept
// (it already committed) and the error is shown as a warning.
// ============================================================================

async function afterWrite({ op, ride, sourceNode, replicaNode }) {
  console.log(`[replication TODO] ${op} ride ${ride.ride_id}: node ${sourceNode} -> node ${replicaNode}`);
}

module.exports = { afterWrite };
