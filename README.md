# STADVDB MCO2 – Group 10

A distributed database web application for NYC taxi ride records, implemented using Node.js, Express, and MySQL across three database nodes.

The same application code runs on all three nodes. Each node is configured through its own `.env` file using a different `NODE_ID`.

## 1. System Architecture

The system consists of three MySQL nodes:

| Node | Role | Data stored |
|---|---|---|
| Node 1 | Central | All ride records |
| Node 2 | Manhattan fragment | Records where `pickup_borough = 'Manhattan'` |
| Node 3 | Other boroughs fragment | Records from all other boroughs |

Node 1 stores the complete dataset, while Nodes 2 and 3 contain non-overlapping horizontal fragments. Each ride is stored on the central node and its corresponding owner fragment.

The expected distribution is:

- Node 1: 20,000 rows
- Node 2: 10,000 rows
- Node 3: 10,000 rows

## 2. Application Features

- Search rides by ID, borough, zone, payment type, and date range.
- Add, update, and delete ride records.
- Generate reports showing ride counts, total and average fares, and average distances.
- View node availability, row counts, transaction isolation settings, and replication logs.
- Run concurrency and failure/recovery simulations through the `/simulate` page.

## 3. Distributed Database Design

### Data access and fragmentation

The application routes database operations according to the ride's borough and the node responsible for its data.

- Borough-specific searches are directed to the corresponding fragment, with a central-node fallback.
- Searches without a borough filter, individual ride lookups, and reports use the central node, with fallback behavior where applicable.
- A ride's borough determines which fragment owns its record.

This allows users to interact with the application without manually selecting a database node.

### Write routing

Writes are performed on the node that owns the ride when possible. Otherwise, the application uses the central node or an available copy as a fallback.

New ride IDs begin at 50,000,000. Separate offsets are used for different application-node paths to reduce ID collisions.

## 4. Replication Strategy

The system uses an update-anywhere replication model with partitioned ownership.

Every ride has two copies:

1. Its central copy on Node 1.
2. Its owner-fragment copy on Node 2 or Node 3.

After a successful insert, update, or delete, the application attempts to replicate the change to the other copy.

### Replication operations

- **Insert and update:** Use `INSERT ... ON DUPLICATE KEY UPDATE` to apply the complete ride record.
- **Delete:** Remove the corresponding ride using its `ride_id`.
- **Idempotency:** Reapplying an insert/update or delete is safe, which supports retry and recovery.

Replication is performed after the local database transaction commits. It is not a distributed two-phase commit: a local write can remain committed even if replication to the other node fails.

## 5. Concurrency Control and Isolation

### Global locking

The application uses MySQL named locks through `GET_LOCK()` on Node 1 to coordinate writes affecting the same ride.

- The lock is identified by `ride:<ride_id>`.
- Updates and deletes acquire the lock before modifying a ride.
- The lock is held through replication and released afterward.
- Writers modifying different rides can proceed independently.
- If Node 1 is unreachable, writes can proceed without the global lock to preserve availability. However, global write ordering is not guaranteed during that period.

Inserts use independently generated IDs and do not acquire the per-ride global lock.

### Transaction isolation

The default isolation level is `REPEATABLE READ`.

The application supports:

- `READ UNCOMMITTED`
- `READ COMMITTED`
- `REPEATABLE READ`
- `SERIALIZABLE`

The isolation level can be changed through the Status page or the `/status/isolation` endpoint. Changes apply to new transactions handled by that application process. Setting `ISOLATION_LEVEL` in `.env` configures the default after restart.

The selected isolation level controls transaction read behavior. The global lock provides additional coordination for concurrent updates and deletes across nodes.

## 6. Failure and Recovery

The system uses a durable replication log stored in a table named `replication_log`.

When a replica is unreachable and a write cannot be replicated:

1. The local write remains committed.
2. The application records the missed operation in `replication_log` with a `PENDING` status.
3. The log stores the operation, ride ID, payload, source node, and target node.
4. A recovery worker periodically checks for pending replication entries.
5. When the target node becomes available, the worker reconciles the target using the current committed state on the source node.
6. The log entry is marked `APPLIED` after successful replication.

Recovery is designed to apply the latest committed state instead of blindly replaying potentially outdated row values. This helps prevent an older queued operation from overwriting a newer version.

The recovery worker runs periodically, with a default interval of three seconds.

### Recovery limitations

- Pending logs are stored on the source node, so they cannot be accessed while that source node itself is unavailable.
- If Node 1 is unavailable, global locking is bypassed to preserve write availability. Concurrent writes during this period may not have global serialization.
- Non-connectivity replay errors can eventually mark an entry as `FAILED`, requiring further investigation or manual handling.

## 7. Project Structure

```text
server.js
.env.example
package.json
package-lock.json

deploy/
  install.sh
  mco2-app.service

sql/
  00_extract_dataset.sql
  01_setup_ids.sql
  02_setup_recovery.sql

src/
  config.js
  db.js
  replication.js
  rides.js
  router.js
  simulate.js

test/
  cases.js
  recovery.js
  throughput.js

views/
  error.ejs
  form.ejs
  reports.ejs
  rides.ejs
  simulate.ejs
  status.ejs
  partials/
```

## 8. Deployment

The same application is deployed on all three CCS Cloud nodes. Each node uses a different node ID.

### Requirements

- Node.js
- MySQL
- Git
- Network connectivity between the database nodes

### Installation

On each node, clone the repository and run the installation script with the appropriate node ID:

```bash
apt install -y git
git clone <repository-url> /root/mco2-app

# Node 1
bash /root/mco2-app/deploy/install.sh 1

# Node 2
bash /root/mco2-app/deploy/install.sh 2

# Node 3
bash /root/mco2-app/deploy/install.sh 3
```

The installation script configures the application, installs dependencies, and starts the application as a systemd service.

### Application URLs

| Node | URL |
|---|---|
| Node 1 | `http://103.231.240.136:10079` |
| Node 2 | `http://103.231.240.136:10080` |
| Node 3 | `http://103.231.240.136:10081` |

### Updating the application

After pulling changes on a node:

```bash
cd /root/mco2-app
git pull
npm install
systemctl restart mco2-app
```

To view application logs:

```bash
journalctl -u mco2-app -f
```

## 9. Local Development

Clone the repository and install dependencies:

```bash
npm install
```

Create a local `.env` file based on `.env.example`. Configure the database connection details and use the forwarded database ports when connecting from a local machine.

Example local settings:

```env
NODE_ID=1
PORT=3000
DB_USER=ddb
DB_PASS=<database-password>

NODE1_HOST=103.231.240.136
NODE1_PORT=61078
NODE1_DB=mco2

NODE2_HOST=103.231.240.136
NODE2_PORT=61079
NODE2_DB=mco2

NODE3_HOST=103.231.240.136
NODE3_PORT=61080
NODE3_DB=mco2

ISOLATION_LEVEL=REPEATABLE READ
```

Start the application:

```bash
npm start
```

The application will be available at `http://localhost:3000`.

Never commit the actual `.env` file or database credentials.

## 10. Simulators and Test Scripts

### Browser-based simulator

Open `/simulate` through the deployed application to run the concurrency and failure/recovery scenarios.

**Concurrency cases:**

1. Concurrent reads of the same data item.
2. A write operation concurrent with reads of the same data item.
3. Concurrent writes to the same data item.

The simulator allows different write variants and isolation levels to be selected.

**Failure and recovery cases:**

1. Central node failure while a fragment node continues writing.
2. Central node recovery and replication replay.
3. Fragment node failure while the central node continues writing.
4. Fragment node recovery and replication replay.

The simulator displays operation timelines, replication log entries, and final data consistency across the nodes.

### Automated test scripts

The repository includes three test scripts:

| Script | Purpose |
|---|---|
| `test/cases.js` | Concurrency and replication tests across the supported isolation levels |
| `test/recovery.js` | Failure and recovery scenarios across the central and fragment nodes |
| `test/throughput.js` | Read/write throughput, latency, and anomaly measurements |

Run scripts from the repository root using a correctly configured `.env` file:

```bash
node test/cases.js
node test/recovery.js
node test/throughput.js
```

The scripts can generate JSONL result files in the `test/` directory when executed.

The recovery test harness supports simulated failure mode by default. Its manual and SSH modes can be used for actual MySQL service shutdown tests when properly configured.

For throughput testing, set `TEST_DELAY_MS=0` on all application nodes and restart the services before running the benchmark.

### Validation performed

The browser-based simulators were used to validate the required concurrency and recovery scenarios.

- Each of the three concurrency case types was executed three times.
- Each recovery scenario was executed three times for both Manhattan and Brooklyn.
- The isolation-level behavior was compared using all four supported levels.
- The final status check showed all three nodes online and zero pending replication writes.

The recovery simulations used application-level failure simulation. They should not be interpreted as actual MySQL service shutdown tests.

## 11. Configuration Reference

| Variable | Description |
|---|---|
| `NODE_ID` | Identifies the application node (1, 2, or 3) |
| `PORT` | Application server port |
| `DB_USER` | MySQL application username |
| `DB_PASS` | MySQL application password |
| `NODE1_HOST` / `NODE1_PORT` | Central database connection |
| `NODE2_HOST` / `NODE2_PORT` | Manhattan database connection |
| `NODE3_HOST` / `NODE3_PORT` | Other-boroughs database connection |
| `ISOLATION_LEVEL` | Default transaction isolation level |
| `USE_GLOBAL_LOCK` | Enables or disables global write locking |
| `TEST_DELAY_MS` | Artificial write delay used for concurrency demonstrations |

## 12. Known Limitations

- Replication is asynchronous relative to the local transaction commit; a replica may temporarily lag behind its source.
- The global lock depends on Node 1 and is bypassed when Node 1 is unreachable.
- Recovery logs are stored on the source node.
- Application-level failure simulation does not fully reproduce all failure conditions associated with an actual database service or machine outage.
- Throughput and latency measurements depend on the environment and test configuration.

