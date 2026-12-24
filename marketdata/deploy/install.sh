#!/usr/bin/env bash
# Install the collector on a fresh Ubuntu LTS server (run as root, review it first).
#
#   sudo REPO_URL=https://github.com/<you>/trading-strategies.git bash marketdata/deploy/install.sh
#
# Idempotent: rerunning it updates the code and the units. What it does:
#   1. chrony (clock discipline: receive timestamps are only as good as the clock), git, uv
#   2. a system user "collector" that owns the data and nothing else
#   3. the code in /opt/market-data-collector, its locked dependencies (no dev tools)
#   4. data in /srv/market-data (put this on a disk sized for at least 4 GB/day of raw
#      data plus the tables; busy days are larger)
#   5. per venue: one systemd service, a daily validation timer (00:30 UTC) and a planned
#      daily restart (23:50 UTC)
set -euo pipefail

REPO_URL="${REPO_URL:?set REPO_URL to the git URL of this repository}"
APP_DIR=/opt/market-data-collector
DATA_DIR=/srv/market-data
VENUES=(binance_usdm hyperliquid)

if [[ $EUID -ne 0 ]]; then
    echo "run as root" >&2
    exit 1
fi

apt-get update
apt-get install -y chrony git curl
systemctl enable --now chrony

if ! command -v uv >/dev/null; then
    curl -LsSf https://astral.sh/uv/install.sh | env UV_INSTALL_DIR=/usr/local/bin sh
fi

id collector >/dev/null 2>&1 || useradd --system --home "$APP_DIR" --shell /usr/sbin/nologin collector

if [[ -d "$APP_DIR/.git" ]]; then
    git -C "$APP_DIR" pull --ff-only
else
    git clone "$REPO_URL" "$APP_DIR"
fi
mkdir -p "$APP_DIR/logs" "$DATA_DIR/reports"
chown -R collector:collector "$APP_DIR" "$DATA_DIR"
sudo -u collector env UV_CACHE_DIR="$APP_DIR/.uv-cache" \
    uv sync --project "$APP_DIR" --frozen --no-dev --no-group notebook

install -m 0644 "$APP_DIR"/marketdata/deploy/market-data-collector@.service /etc/systemd/system/
install -m 0644 "$APP_DIR"/marketdata/deploy/market-data-validate@.service /etc/systemd/system/
install -m 0644 "$APP_DIR"/marketdata/deploy/market-data-validate@.timer /etc/systemd/system/
install -m 0644 "$APP_DIR"/marketdata/deploy/market-data-restart@.service /etc/systemd/system/
install -m 0644 "$APP_DIR"/marketdata/deploy/market-data-restart@.timer /etc/systemd/system/
systemctl daemon-reload
for venue in "${VENUES[@]}"; do
    systemctl enable --now "market-data-collector@$venue"
    systemctl enable --now "market-data-validate@$venue.timer"
    systemctl enable --now "market-data-restart@$venue.timer"
done

chronyc tracking
systemctl --no-pager status "market-data-collector@*"
