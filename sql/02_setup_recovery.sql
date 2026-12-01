-- Run once on EACH node (Node 1, 2 and 3) to store durable replication recovery logs.
-- Also ensured automatically on app startup by src/replication.js.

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
);
