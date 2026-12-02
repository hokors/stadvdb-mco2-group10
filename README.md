# STADVDB MCO2 – Group 10 web app

One Node.js + Express app. The **same code runs on all 3 nodes**; only `.env` changes (`NODE_ID=1/2/3`).

## What it does
- **Search** rides by ID, borough, zone, payment type, date range (paged)
- **Add / edit / delete** rides (borough is locked after creation because it decides which node holds the row)
- **Reports**: rides, total/avg fare and avg distance by borough, payment type and month
- **Status** (team/demo page): which nodes are online, row counts, and a switch for the transaction isolation level

## Distributed design (already built)
| Node | Holds |
|---|---|
| Node 1 (central) | all rows |
| Node 2 | `pickup_borough = 'Manhattan'` |
| Node 3 | every other borough |

- **Transparency:** pages never pick a node. `src/router.js` and `src/rides.js` decide:
  - Search with a borough → that borough's fragment node (fallback: Node 1)
  - Search without a borough, ride lookups, reports → Node 1 (fallback: Node 2 + Node 3 combined)
- **Writes:** run on the node the user is connected to if it holds that row, otherwise on Node 1 (falling back to the row's other copy if the primary target is down), inside a transaction at the chosen isolation level.
- **New IDs:** start at 50,000,000; each app-node → target-node path gets its own offset (step 10), so IDs never collide.
- **Recovery:** when a replica node is down, `src/replication.js` logs the missed write in `replication_log` (`PENDING`) and replays it automatically (`APPLIED`) when the node comes back online.
- The small grey footer shows which node answered. It's there for the demo; remove it if you want full transparency.

## What Members 2 and 3 add
Everything goes in **`src/replication.js` → `afterWrite()`**, called after every committed insert/update/delete with the row, the node it was written on, and the node that still needs it.
- Member 2: apply the change to the replica node (and any locking/concurrency strategy)
- Member 3: if the replica is down, keep the change and replay it when the node comes back

## Files
```
server.js            routes + form validation
src/config.js        reads .env
src/db.js            one connection pool per node, transactions, isolation level, health check
src/router.js        fragmentation rule + which node to read/write
src/rides.js         search / get / reports / insert / update / delete
src/replication.js   hook for replication + recovery (Members 2 & 3)
views/               EJS pages
sql/01_setup_ids.sql run once per node
deploy/              systemd service file
```

## Deploy on a CCS Cloud node (do this on all 3)
In the Proxmox console of the node, as root:

```bash
apt install -y git
git clone <your repo url> /root/mco2-app
bash /root/mco2-app/deploy/install.sh 1     # use 2 on Node 2, 3 on Node 3
```
The script installs Node.js, the packages, writes `.env`, runs `sql/01_setup_ids.sql`, and starts the app as a service.

Open: Node 1 http://103.231.240.136:10079 · Node 2 :10080 · Node 3 :10081

Update after code changes: `cd /root/mco2-app && git pull && npm install && systemctl restart mco2-app`
Logs: `journalctl -u mco2-app -f`

## Run locally (for development)
Create `.env` from `.env.example` using the public address and forwarded ports
(`NODE1_HOST=103.231.240.136`, `NODE1_PORT=61078`, Node 2 `61079`, Node 3 `61080`) and `PORT=3000`, then:
```bash
npm install
npm start      # http://localhost:3000
```


## Concurrency control and replication

### Replication
`src/replication.js` → `afterWrite({ op, ride, sourceNode, replicaNode })` is called after every committed insert, update or delete, while the row's global lock is still held. It applies the same change to the other copy of the ride, in a transaction on `replicaNode`:

- `insert` / `update`: `INSERT ... ON DUPLICATE KEY UPDATE` with the full row (never deltas)
- `delete`: `DELETE ... WHERE ride_id = ?` (deleting a missing row counts as success)

The operation is idempotent, so it is safe to retry or replay. If it throws, the original write stays committed and the user sees a warning.

**Model:** multi-master (update-anywhere) with partitioned ownership.
- Node 1 holds every ride; Node 2 owns Manhattan and Node 3 owns the other boroughs. Every ride therefore has exactly two copies: the central copy and its owner fragment.
- A write runs first on the node the user is connected to if that node holds the ride, otherwise on Node 1, and is then replicated to the other copy (`writeTarget` and `replicaOf` in `src/router.js`).
- Replication happens in the same request, right after the local commit. It is not two-phase commit: if the replica write fails, the local commit stays.

### Global concurrency control
`src/db.js` → `withGlobalLock(rideId, fn, timeoutSec = 10)` takes a per-ride named lock (`GET_LOCK('ride:<id>')`) on **Node 1**, through a separate connection pool.

- `updateRide` and `deleteRide` (`src/rides.js`) take the lock, re-read the current row, commit, replicate, and only then release it. Writers of the same ride are serialized across all nodes; writers of different rides do not wait for each other.
- A writer that cannot get the lock within 10 seconds gets an error and nothing is applied.
- If Node 1 is unreachable, the write runs without the lock so the other nodes stay available. Global ordering is not guaranteed during that time.
- Inserts take no lock, because each path generates IDs from its own offset.

### Isolation level
The default is **REPEATABLE READ**. It can be changed per node on the Status page (or `POST /status/isolation`); a restart resets it. In our tests, REPEATABLE READ had the same write throughput as the weaker levels, with no dirty or non-repeatable reads, and about 26% more write throughput than SERIALIZABLE. The isolation level only affects what readers see and what writers cost; consistency between the copies comes from the global lock.

### Experiment settings (`.env`)
| Variable | Meaning |
|---|---|
| `USE_GLOBAL_LOCK` | `true` by default. `false` turns the global lock off, to demonstrate what happens without it |
| `TEST_DELAY_MS` | Holds each write's transaction open for this many milliseconds so concurrent operations overlap predictably. Use `3000` for the concurrency demos and `0` for normal use and throughput tests |

Restart the service after changing `.env`: `systemctl restart mco2-app`.

### Simulator and tests
- **`/simulate`** page (`src/simulate.js`, `views/simulate.ejs`): runs the three cases in the browser against the live nodes and shows each node's final value and whether the copies agree.
  - Case 1: concurrent reads of the same ride
  - Case 2: a write (update or delete) with concurrent reads
  - Case 3: concurrent writes to the same ride
- **`test/cases.js`**: all cases at all four isolation levels, three runs each. Results are appended to `test/results.jsonl`.
- **`test/throughput.js`**: a mixed read/write load per isolation level. Results are appended to `test/throughput.jsonl`.
- Run the scripts from the repo root with a `.env` that uses the public host and forwarded ports (see "Run locally"). `APP1_URL`, `APP2_URL` and `APP3_URL` override the app addresses. They use `node:http` because the built-in `fetch` refuses port 10080.
- **Consistency check:** Node 1 and the ride's owner fragment hold the identical row (or both lack it), and the other fragment holds no copy.

### Recovery (open work)
Replication currently assumes the replica node is up. If it is down, the change exists only on the node where it was written, and the copies stay different until someone repairs them. Recovery should:

1. Record each missed change durably when the replica write fails (for example a log table on the source node), not only in memory.
2. Replay it once the node is back (periodic retry, health check or start-up).
3. Replay safely: in order per ride, under that ride's global lock, applying the ride's current row from the source node and removing the log entry only after the replica write succeeds.
4. Be tested with a node's MySQL service stopped (not just the web app), covering a fragment node down, Node 1 down, a node failing mid-write, and a long outage with many queued changes.

The hook for this is `afterWrite()` in `src/replication.js`.