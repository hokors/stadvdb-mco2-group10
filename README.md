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
