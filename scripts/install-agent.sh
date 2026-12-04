#!/usr/bin/env bash
set -euo pipefail

CONTROL_URL=""
INSTALL_DIR="/opt/taskflow-agent"
BINARY_PATH=""
NODE_ID=""
NODE_NAME=""
LISTEN_PORT="8081"
ADVERTISE_ENDPOINT=""
ZONE="default"
MAX_SLOTS=""
TAGS="Process,Git-Sync,linux"
ENABLE_SYSTEMD=0
START_NOW=0

usage() {
  cat <<'EOF'
Usage: install-agent.sh --control-url <URL> [OPTIONS]

Required:
  --control-url <URL>          TaskFlow Control URL (e.g. http://192.168.10.10:8080)

Options:
  --install-dir <DIR>          Installation directory (default: /opt/taskflow-agent)
  --binary <PATH>              Path to taskflow-agent binary (auto-detected if omitted)
  --node-id <ID>               Worker node ID (default: sanitized hostname)
  --node-name <NAME>           Display name (default: hostname)
  --listen-port <PORT>         Agent RPC port (default: 8081)
  --advertise-endpoint <URL>   Reachable agent URL (auto-probed outbound IPv4 if omitted)
  --zone <ZONE>                Scheduling zone label (default: default)
  --max-slots <N>              Max concurrent task slots (default: CPU cores clamped 1..64)
  --tags <T1,T2,...>           Comma-separated capability tags (default: Process,Git-Sync,linux)
  --systemd                    Install & enable systemd service taskflow-agent.service
  --start                      Start daemon in background if --systemd is not used
  -h, --help                   Show this help
EOF
}

require_arg() {
  if [[ "$2" -lt 2 ]]; then
    echo "ERROR: option '$1' requires a value." >&2
    usage
    exit 1
  fi
}

normalize_node_id() {
  local raw="$1"
  local clean
  clean="$(printf '%s' "${raw}" | tr '[:upper:]' '[:lower:]' | sed -E 's/[^a-z0-9]+/-/g; s/^-+//; s/-+$//')"
  if [[ -n "${clean}" ]]; then
    printf '%s' "${clean}"
  else
    printf 'node-01'
  fi
}

escape_toml() {
  printf '%s' "$1" | sed 's/\\/\\\\/g; s/"/\\"/g'
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --control-url) require_arg "$1" "$#"; CONTROL_URL="$2"; shift 2 ;;
    --install-dir) require_arg "$1" "$#"; INSTALL_DIR="$2"; shift 2 ;;
    --binary) require_arg "$1" "$#"; BINARY_PATH="$2"; shift 2 ;;
    --node-id) require_arg "$1" "$#"; NODE_ID="$2"; shift 2 ;;
    --node-name) require_arg "$1" "$#"; NODE_NAME="$2"; shift 2 ;;
    --listen-port) require_arg "$1" "$#"; LISTEN_PORT="$2"; shift 2 ;;
    --advertise-endpoint) require_arg "$1" "$#"; ADVERTISE_ENDPOINT="$2"; shift 2 ;;
    --zone) require_arg "$1" "$#"; ZONE="$2"; shift 2 ;;
    --max-slots) require_arg "$1" "$#"; MAX_SLOTS="$2"; shift 2 ;;
    --tags) require_arg "$1" "$#"; TAGS="$2"; shift 2 ;;
    --systemd) ENABLE_SYSTEMD=1; shift ;;
    --start) START_NOW=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option: $1" >&2; usage; exit 1 ;;
  esac
done

if [[ -z "${CONTROL_URL}" ]]; then
  echo "ERROR: --control-url is required." >&2
  usage
  exit 1
fi
CONTROL_URL="${CONTROL_URL%/}"

if ! command -v git >/dev/null 2>&1; then
  echo "ERROR: git executable is required by taskflow-agent." >&2
  exit 1
fi
echo "[install] Git detected: $(git --version)"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
if [[ -z "${BINARY_PATH}" ]]; then
  for cand in \
    "${SCRIPT_DIR}/taskflow-agent" \
    "${SCRIPT_DIR}/../bin/taskflow-agent" \
    "${SCRIPT_DIR}/../target/release/taskflow-agent" \
    "./taskflow-agent" \
    "./bin/taskflow-agent"; do
    if [[ -f "${cand}" ]]; then
      BINARY_PATH="${cand}"
      break
    fi
  done
fi

if [[ -z "${BINARY_PATH}" || ! -f "${BINARY_PATH}" ]]; then
  echo "ERROR: taskflow-agent binary not found; pass --binary <PATH>." >&2
  exit 1
fi

RAW_HOST="$(hostname 2>/dev/null || echo 'node-01')"
if [[ -z "${NODE_NAME}" ]]; then
  NODE_NAME="${RAW_HOST}"
fi
if [[ -z "${NODE_ID}" ]]; then
  NODE_ID="$(normalize_node_id "${RAW_HOST}")"
else
  NODE_ID="$(normalize_node_id "${NODE_ID}")"
fi

if [[ -z "${MAX_SLOTS}" ]]; then
  CORES="$(nproc 2>/dev/null || echo 4)"
  if (( CORES < 1 )); then CORES=1; fi
  if (( CORES > 64 )); then CORES=64; fi
  MAX_SLOTS="${CORES}"
fi

probe_ip() {
  local ctrl="$1"
  if command -v python3 >/dev/null 2>&1; then
    python3 - "${ctrl}" <<'PYEOF'
import socket, sys, urllib.parse
u = urllib.parse.urlparse(sys.argv[1])
host = u.hostname or "127.0.0.1"
port = u.port or (443 if u.scheme == "https" else 80)
if host in ("localhost", "127.0.0.1", "::1"):
    print("127.0.0.1")
    raise SystemExit(0)
try:
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.connect((host, port))
    ip = s.getsockname()[0]
    s.close()
    print(ip or "127.0.0.1")
except Exception:
    print("127.0.0.1")
PYEOF
    return
  fi
  echo "127.0.0.1"
}

if [[ -z "${ADVERTISE_ENDPOINT}" ]]; then
  OUTBOUND_IP="$(probe_ip "${CONTROL_URL}")"
  ADVERTISE_ENDPOINT="http://${OUTBOUND_IP}:${LISTEN_PORT}"
else
  ADVERTISE_ENDPOINT="${ADVERTISE_ENDPOINT%/}"
fi

mkdir -p "${INSTALL_DIR}/bin" "${INSTALL_DIR}/config" "${INSTALL_DIR}/data/workspaces/${NODE_ID}" "${INSTALL_DIR}/data/logs"
TARGET_BIN="${INSTALL_DIR}/bin/taskflow-agent"
if [[ ! -e "${TARGET_BIN}" || ! "${BINARY_PATH}" -ef "${TARGET_BIN}" ]]; then
  cp "${BINARY_PATH}" "${TARGET_BIN}"
fi
chmod +x "${TARGET_BIN}"

TAGS_TOML="$(printf '%s' "${TAGS}" | awk -F',' '{
  printf "[";
  for (i = 1; i <= NF; i++) {
    gsub(/^[ \t]+|[ \t]+$/, "", $i);
    gsub(/\\/, "\\\\", $i);
    gsub(/"/, "\\\"", $i);
    if (length($i) > 0) {
      if (printed++) printf ", ";
      printf "\"%s\"", $i;
    }
  }
  printf "]";
}')"

WS_TOML="$(escape_toml "${INSTALL_DIR}/data/workspaces/${NODE_ID}")"
NODE_ID_TOML="$(escape_toml "${NODE_ID}")"
NODE_NAME_TOML="$(escape_toml "${NODE_NAME}")"
CTRL_TOML="$(escape_toml "${CONTROL_URL}")"
ADV_TOML="$(escape_toml "${ADVERTISE_ENDPOINT}")"
ZONE_TOML="$(escape_toml "${ZONE}")"

cat > "${INSTALL_DIR}/config/agent.toml" <<EOF
[application]
name = "taskflow-agent"

[initiators.git-workspace]
enabled = true

[initiators.git-workspace.config]
workspace_root = "${WS_TOML}"
git_user_name = "TaskFlow ${NODE_NAME_TOML}"
git_user_email = "${NODE_ID_TOML}@localhost"

[modules.session-supervisor]
enabled = true

[modules.session-supervisor.config]
node_id = "${NODE_ID_TOML}"
control_url = "${CTRL_TOML}"
safepoint_interval_secs = 10

[modules.heartbeat-reporter]
enabled = true

[modules.heartbeat-reporter.config]
node_id = "${NODE_ID_TOML}"
node_name = "${NODE_NAME_TOML}"
advertise_endpoint = "${ADV_TOML}"
zone = "${ZONE_TOML}"
capability_tags = ${TAGS_TOML}
max_slots = ${MAX_SLOTS}
control_url = "${CTRL_TOML}"
interval_secs = 5
auto_register = true
workspace_root = "${WS_TOML}"

[modules.agent-rpc]
enabled = true

[modules.agent-rpc.config]
listen_addr = "0.0.0.0:${LISTEN_PORT}"

[messaging]
default_queue_capacity = 128
per_shard_capacity = 64
publish_when_full = "reject"

[shutdown]
grace_period_secs = 30
EOF

cat > "${INSTALL_DIR}/start-agent.sh" <<EOF
#!/usr/bin/env bash
set -euo pipefail
cd "${INSTALL_DIR}"
exec "${TARGET_BIN}" --config "${INSTALL_DIR}/config/agent.toml"
EOF
chmod +x "${INSTALL_DIR}/start-agent.sh"

echo "[install] Configured node '${NODE_ID}' -> control=${CONTROL_URL}, advertise=${ADVERTISE_ENDPOINT}"

if [[ "${ENABLE_SYSTEMD}" -eq 1 ]]; then
  UNIT_PATH="/etc/systemd/system/taskflow-agent.service"
  cat > "${UNIT_PATH}" <<EOF
[Unit]
Description=TaskFlow Worker Agent (${NODE_ID})
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=${INSTALL_DIR}
ExecStart=${TARGET_BIN} --config ${INSTALL_DIR}/config/agent.toml --hosting-mode systemd
Restart=always
RestartSec=3
KillSignal=SIGTERM
TimeoutStopSec=40

[Install]
WantedBy=multi-user.target
EOF
  systemctl daemon-reload
  systemctl enable --now taskflow-agent.service
  echo "[install] Systemd service taskflow-agent.service enabled and started."
elif [[ "${START_NOW}" -eq 1 ]]; then
  nohup "${TARGET_BIN}" --config "${INSTALL_DIR}/config/agent.toml" \
    >"${INSTALL_DIR}/data/logs/agent.log" 2>&1 &
  AGENT_PID=$!
  echo "${AGENT_PID}" > "${INSTALL_DIR}/data/agent.pid"
  echo "[install] Started background agent (PID ${AGENT_PID})."
fi

if [[ "${ENABLE_SYSTEMD}" -eq 1 || "${START_NOW}" -eq 1 ]]; then
  confirmed=0
  for _ in $(seq 1 30); do
    nodes_json="$(curl --noproxy '*' -sf "${CONTROL_URL}/api/v1/nodes" 2>/dev/null || true)"
    if [[ -n "${nodes_json}" ]]; then
      if command -v python3 >/dev/null 2>&1; then
        if python3 - "${nodes_json}" "${NODE_ID}" <<'PYEOF' >/dev/null 2>&1
import json, sys
nodes = json.loads(sys.argv[1])
target = sys.argv[2]
ok = any(
    n.get("node_id") == target
    and n.get("admin_status") == "ONLINE"
    and n.get("health_status") == "HEALTHY"
    for n in nodes
)
sys.exit(0 if ok else 1)
PYEOF
        then
          confirmed=1
          break
        fi
      elif grep -Fq "\"node_id\":\"${NODE_ID}\"" <<< "${nodes_json}"; then
        confirmed=1
        break
      fi
    fi
    sleep 0.5
  done
  if [[ "${confirmed}" -eq 1 ]]; then
    echo "[install] Node '${NODE_ID}' confirmed ONLINE/HEALTHY on Control (${CONTROL_URL})."
  else
    echo "[install] WARNING: Node '${NODE_ID}' not yet ONLINE/HEALTHY on ${CONTROL_URL}/api/v1/nodes (check logs at ${INSTALL_DIR}/data/logs/agent.log)."
  fi
else
  echo "[install] Run '${INSTALL_DIR}/start-agent.sh' to start and auto-register."
fi
