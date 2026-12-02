#!/usr/bin/env bash
# One-command setup on a CCS Cloud node.
# Usage (as root, from anywhere):   bash /root/mco2-app/deploy/install.sh <NODE_ID>
# Safe to run again after a `git pull`.
set -e
NODE_ID="$1"
if [[ "$NODE_ID" != "1" && "$NODE_ID" != "2" && "$NODE_ID" != "3" ]]; then
  echo "Usage: bash deploy/install.sh <1|2|3>"; exit 1
fi
APP_DIR="$(cd "$(dirname "$0")/.." && pwd)"
cd "$APP_DIR"

echo "== Installing Node.js (if missing)"
command -v node >/dev/null || (apt-get update && apt-get install -y nodejs npm)

echo "== Installing app packages"
npm install --omit=dev

echo "== Writing .env for Node $NODE_ID"
if [ ! -f .env ]; then cp .env.example .env; fi
sed -i "s/^NODE_ID=.*/NODE_ID=$NODE_ID/" .env

echo "== DB setup (auto-increment IDs + indexes + recovery log; errors about existing indexes are OK)"
mysql --force mco2 < sql/01_setup_ids.sql || true
mysql --force mco2 < sql/02_setup_recovery.sql || true

echo "== Installing service"
sed "s#/root/mco2-app#$APP_DIR#" deploy/mco2-app.service > /etc/systemd/system/mco2-app.service
systemctl daemon-reload
systemctl enable mco2-app >/dev/null
systemctl restart mco2-app
sleep 2
systemctl --no-pager --lines=5 status mco2-app
echo "== Done. App for Node $NODE_ID is running on port 80."
