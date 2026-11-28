// Reads settings from .env so the SAME code runs on all 3 nodes.
require('dotenv').config({ quiet: true });

const NODE_ID = parseInt(process.env.NODE_ID || '1', 10);

// Connection info for every node, keyed by node number.
const nodes = {
  1: { host: process.env.NODE1_HOST, port: +process.env.NODE1_PORT || 3306, database: process.env.NODE1_DB || 'mco2' },
  2: { host: process.env.NODE2_HOST, port: +process.env.NODE2_PORT || 3306, database: process.env.NODE2_DB || 'mco2' },
  3: { host: process.env.NODE3_HOST, port: +process.env.NODE3_PORT || 3306, database: process.env.NODE3_DB || 'mco2' },
};

const ISOLATION_LEVELS = ['READ UNCOMMITTED', 'READ COMMITTED', 'REPEATABLE READ', 'SERIALIZABLE'];

module.exports = {
  NODE_ID,
  PORT: parseInt(process.env.PORT || '3000', 10),
  DB_USER: process.env.DB_USER,
  DB_PASS: process.env.DB_PASS,
  nodes,
  ISOLATION_LEVELS,
  DEFAULT_ISOLATION: ISOLATION_LEVELS.includes(process.env.ISOLATION_LEVEL)
    ? process.env.ISOLATION_LEVEL
    : 'REPEATABLE READ',
};
