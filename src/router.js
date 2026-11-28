// Fragmentation rules and node routing (this is what gives the user transparency:
// pages call these helpers and never need to know where a row physically lives).
const { NODE_ID } = require('./config');

const BOROUGHS = ['Manhattan', 'Brooklyn', 'Queens', 'Bronx', 'Staten Island', 'EWR'];

// Horizontal fragmentation rule:
//   Node 2 = pickup_borough = 'Manhattan'
//   Node 3 = every other borough
//   Node 1 = all rows
function fragmentNode(borough) {
  return borough === 'Manhattan' ? 2 : 3;
}

// Which node a write should be executed on first.
// The node the user is connected to handles the write if it holds that row;
// otherwise the write goes to the central node (Node 1).
function writeTarget(borough) {
  if (NODE_ID === 1) return 1;
  if (fragmentNode(borough) === NODE_ID) return NODE_ID;
  return 1;
}

// The other node that also holds a copy of this row (where the write must be replicated to).
function replicaOf(nodeId, borough) {
  return nodeId === 1 ? fragmentNode(borough) : 1;
}

module.exports = { BOROUGHS, fragmentNode, writeTarget, replicaOf };
