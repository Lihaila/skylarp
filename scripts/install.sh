#!/usr/bin/env bash
# skylarp one-line Linux VPS installer (amd64 & arm64)
# Usage:
#   curl -fsSL https://raw.githubusercontent.com/Lihaila/skylarp/main/scripts/install.sh | sudo bash
# Uninstall:
#   curl -fsSL https://raw.githubusercontent.com/Lihaila/skylarp/main/scripts/install.sh | sudo bash -s -- --uninstall
set -euo pipefail

REPO="Lihaila/skylarp"
VERSION="${SKYLARP_VERSION:-latest}"
PORT_START="${SKYLARP_PORT_START:-55100}"
PORT_END="${SKYLARP_PORT_END:-55107}"
SNI="${SKYLARP_SNI:-www.bing.com}"
NODE_NAME="${SKYLARP_NAME:-Skylarp-VPS}"
BIN_PATH="/usr/local/bin/skylarp-server"
CFG_DIR="/etc/skylarp"
CFG_PATH="${CFG_DIR}/config.json"
SVC_PATH="/etc/systemd/system/skylarp-server.service"

if [ "${EUID:-$(id -u)}" -ne 0 ]; then
  echo "Please run as root (e.g. curl -fsSL ... | sudo bash)." >&2
  exit 1
fi

if [ "${1:-}" = "--uninstall" ]; then
  echo "==> Uninstalling skylarp-server..."
  systemctl disable --now skylarp-server >/dev/null 2>&1 || true
  rm -f "$SVC_PATH" "$BIN_PATH"
  rm -rf "$CFG_DIR"
  systemctl daemon-reload >/dev/null 2>&1 || true
  echo "skylarp-server removed."
  exit 0
fi

# 1. Detect CPU architecture
RAW_ARCH="$(uname -m)"
case "$RAW_ARCH" in
  x86_64|amd64) ARCH="amd64" ;;
  aarch64|arm64) ARCH="arm64" ;;
  *)
    echo "Unsupported CPU architecture: $RAW_ARCH (supported: amd64, arm64)" >&2
    exit 1
    ;;
esac

# Ensure curl or wget is installed
if ! command -v curl >/dev/null 2>&1 && ! command -v wget >/dev/null 2>&1; then
  if command -v apt-get >/dev/null 2>&1; then
    apt-get update -qq && apt-get install -y -qq curl >/dev/null
  elif command -v dnf >/dev/null 2>&1; then
    dnf install -y -q curl >/dev/null
  elif command -v yum >/dev/null 2>&1; then
    yum install -y -q curl >/dev/null
  fi
fi

dl() {
  if command -v curl >/dev/null 2>&1; then
    curl -fsSL "$1" -o "$2"
  else
    wget -qO "$2" "$1"
  fi
}

fetch_text() {
  if command -v curl >/dev/null 2>&1; then
    curl -fsSL --max-time 8 "$1" 2>/dev/null || true
  else
    wget -qO- --timeout=8 "$1" 2>/dev/null || true
  fi
}

echo "==> [1/5] Tuning kernel BBR & 16MB UDP buffers..."
cat > /etc/sysctl.d/99-skylarp.conf <<'EOF'
net.core.default_qdisc = fq
net.ipv4.tcp_congestion_control = bbr
net.core.rmem_max = 16777216
net.core.wmem_max = 16777216
EOF
sysctl --system >/dev/null 2>&1 || true

echo "==> [2/5] Opening UDP ${PORT_START}:${PORT_END} in firewall..."
if command -v ufw >/dev/null 2>&1 && ufw status | grep -qi "Status: active"; then
  ufw allow "${PORT_START}:${PORT_END}/udp" >/dev/null 2>&1 || true
fi
if command -v firewall-cmd >/dev/null 2>&1 && systemctl is-active --quiet firewalld; then
  firewall-cmd --permanent --add-port="${PORT_START}-${PORT_END}/udp" >/dev/null 2>&1 || true
  firewall-cmd --reload >/dev/null 2>&1 || true
fi
if command -v iptables >/dev/null 2>&1; then
  iptables -C INPUT -p udp --dport "${PORT_START}:${PORT_END}" -j ACCEPT 2>/dev/null || \
    iptables -I INPUT 1 -p udp --dport "${PORT_START}:${PORT_END}" -j ACCEPT
  if command -v netfilter-persistent >/dev/null 2>&1; then
    netfilter-persistent save >/dev/null 2>&1 || true
  elif [ -d /etc/iptables ]; then
    iptables-save > /etc/iptables/rules.v4 2>/dev/null || true
  fi
fi

echo "==> [3/5] Downloading skylarp-server (${ARCH}, ${VERSION})..."
if [ "$VERSION" = "latest" ]; then
  DL_URL="https://github.com/${REPO}/releases/latest/download/skylarp-server-linux-${ARCH}"
else
  DL_URL="https://github.com/${REPO}/releases/download/${VERSION}/skylarp-server-linux-${ARCH}"
fi
TMP_BIN="$(mktemp)"
dl "$DL_URL" "$TMP_BIN"
install -m 0755 "$TMP_BIN" "$BIN_PATH"
rm -f "$TMP_BIN"

echo "==> [4/5] Writing ${CFG_PATH}..."
mkdir -p "$CFG_DIR"
PASSWORD="${SKYLARP_PASSWORD:-}"
if [ -z "$PASSWORD" ] && [ -f "$CFG_PATH" ]; then
  # Reuse existing password on upgrade so existing clients keep working!
  PASSWORD="$(sed -n 's/.*"password"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' "$CFG_PATH" | head -n 1 || true)"
fi
if [ -z "$PASSWORD" ]; then
  PASSWORD="$("$BIN_PATH" -gen-password)"
fi

EXTRA_JSON=""
for ((p=PORT_START+1; p<=PORT_END; p++)); do
  if [ -n "$EXTRA_JSON" ]; then
    EXTRA_JSON="${EXTRA_JSON}, "
  fi
  EXTRA_JSON="${EXTRA_JSON}\":${p}\""
done

cat > "$CFG_PATH" <<EOF
{
  "listen": ":${PORT_START}",
  "extra_listens": [${EXTRA_JSON}],
  "password": "${PASSWORD}",
  "fallback": "${SNI}:443",
  "fec": true,
  "harq": true
}
EOF
chmod 600 "$CFG_PATH"

echo "==> [5/5] Installing & starting systemd service..."
cat > "$SVC_PATH" <<EOF
[Unit]
Description=skylarp multipath FEC/QUIC tunnel server
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
ExecStart=${BIN_PATH} -config ${CFG_PATH}
Restart=on-failure
RestartSec=3
LimitNOFILE=65535

[Install]
WantedBy=multi-user.target
EOF

systemctl daemon-reload
systemctl enable skylarp-server >/dev/null 2>&1
systemctl restart skylarp-server
sleep 1
systemctl is-active --quiet skylarp-server

PUB_IP="$(fetch_text https://api.ipify.org)"
if [ -z "$PUB_IP" ]; then
  PUB_IP="$(fetch_text https://ifconfig.me)"
fi
if [ -z "$PUB_IP" ]; then
  PUB_IP="YOUR_SERVER_IP"
fi

PATHS=$((PORT_END - PORT_START + 1))
LINK="skylarp://${PASSWORD}@${PUB_IP}:${PORT_START}?fec=1&harq=1&look=quic&paths=${PATHS}&ports=${PORT_START}:${PORT_END}&sni=${SNI}#${NODE_NAME}"

# Best-effort terminal QR code for mobile scanning (iPhone / Android Skylark)
if ! command -v qrencode >/dev/null 2>&1; then
  if command -v apt-get >/dev/null 2>&1; then
    apt-get install -y -qq qrencode >/dev/null 2>&1 || true
  elif command -v dnf >/dev/null 2>&1; then
    dnf install -y -q qrencode >/dev/null 2>&1 || true
  elif command -v yum >/dev/null 2>&1; then
    yum install -y -q qrencode >/dev/null 2>&1 || true
  fi
fi

echo ""
echo "========================================================================"
echo "  skylarp-server is LIVE! (UDP ${PORT_START}-${PORT_END}, ${PATHS}-path QUIC + FEC)"
echo "========================================================================"
echo ""
if command -v qrencode >/dev/null 2>&1; then
  echo "Scan this QR code in Skylark v1.2.0+ (iPhone / iPad / Android):"
  echo ""
  qrencode -t ANSIUTF8 -m 1 "$LINK" || true
  echo ""
fi
echo "Or paste this link directly into Skylark (iOS / Android / macOS / Windows / Linux):"
echo ""
echo "  ${LINK}"
echo ""
echo "Important: make sure your cloud provider firewall allows UDP ${PORT_START}-${PORT_END}."
echo "Logs     : journalctl -u skylarp-server -f"
echo "Config   : ${CFG_PATH}"
echo "Uninstall: curl -fsSL https://raw.githubusercontent.com/${REPO}/main/scripts/install.sh | sudo bash -s -- --uninstall"
echo "========================================================================"
