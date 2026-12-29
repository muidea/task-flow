#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
DIST_DIR="${REPO_ROOT}/dist"
VERSION="$(python3 -c "import tomllib, pathlib; print(tomllib.loads(pathlib.Path('${REPO_ROOT}/Cargo.toml').read_text(encoding='utf-8'))['workspace']['package']['version'])")"
PKG_NAME="taskflow-${VERSION}-linux-x86_64"
PKG_DIR="${DIST_DIR}/${PKG_NAME}"
TARBALL="${DIST_DIR}/${PKG_NAME}.tar.gz"
SHA_FILE="${TARBALL}.sha256"

echo "[1/5] Building release binaries (taskflow-control, taskflow-agent)..."
cd "${REPO_ROOT}"
cargo build --workspace --release --bins --locked

echo "[2/5] Preparing staging directory: ${PKG_DIR}"
rm -rf "${PKG_DIR}" "${TARBALL}" "${SHA_FILE}"
mkdir -p \
  "${PKG_DIR}/bin" \
  "${PKG_DIR}/config" \
  "${PKG_DIR}/docs" \
  "${PKG_DIR}/scripts"

cp "${REPO_ROOT}/target/release/taskflow-control" "${PKG_DIR}/bin/taskflow-control"
cp "${REPO_ROOT}/target/release/taskflow-agent" "${PKG_DIR}/bin/taskflow-agent"
chmod +x "${PKG_DIR}/bin/taskflow-control" "${PKG_DIR}/bin/taskflow-agent"

cp "${REPO_ROOT}/README.md" "${PKG_DIR}/README.md"
cp "${REPO_ROOT}/docs/DEPLOYMENT.md" "${PKG_DIR}/docs/DEPLOYMENT.md"
cp "${REPO_ROOT}/scripts/install-control.sh" "${PKG_DIR}/scripts/install-control.sh"
cp "${REPO_ROOT}/scripts/install-agent.sh" "${PKG_DIR}/scripts/install-agent.sh"
cp "${REPO_ROOT}/scripts/uninstall-control.sh" "${PKG_DIR}/scripts/uninstall-control.sh"
cp "${REPO_ROOT}/scripts/uninstall-agent.sh" "${PKG_DIR}/scripts/uninstall-agent.sh"
chmod +x "${PKG_DIR}/scripts/install-control.sh" "${PKG_DIR}/scripts/install-agent.sh" \
  "${PKG_DIR}/scripts/uninstall-control.sh" "${PKG_DIR}/scripts/uninstall-agent.sh"

echo "[3/5] Writing verification cluster configs & scripts..."
cat > "${PKG_DIR}/config/control.toml" <<'EOF'
[application]
name = "taskflow-control"

[initiators.storage]
enabled = true

[initiators.storage.config]
database_url = "sqlite://./data/taskflow.db"

[initiators.builtin-git]
enabled = true

[initiators.builtin-git.config]
repos_dir = "./data/git-repos"
keep_recent_epochs = 2
default_token_ttl_secs = 3600

[modules.node-registry]
enabled = true

[modules.node-registry.config]
health_sweep_interval_secs = 2
suspect_after_secs = 10
unreachable_after_secs = 30

[modules.state-ledger]
enabled = true

[modules.hosting-proxy]
enabled = true

[modules.migration-orchestrator]
enabled = true

[modules.migration-orchestrator.config]
quiesce_timeout_secs = 20
activation_timeout_secs = 30
gc_retain_secs = 30
wait_for_heartbeat = true

# Phase 2 automated scheduler module (disabled by default in v1.1)
[modules.auto-scheduler]
enabled = false

[modules.control-http]
enabled = true

[modules.control-http.config]
listen_addr = "0.0.0.0:19080"
enable_ui = true

[messaging]
default_queue_capacity = 256
per_shard_capacity = 64
publish_when_full = "reject"

[shutdown]
grace_period_secs = 30
EOF

cat > "${PKG_DIR}/config/agent-node-a.toml" <<'EOF'
[application]
name = "taskflow-agent"

[initiators.git-workspace]
enabled = true

[initiators.git-workspace.config]
workspace_root = "./data/workspaces/node-a"
git_user_name = "TaskFlow Agent A"
git_user_email = "taskflow-agent-a@localhost"

[modules.session-supervisor]
enabled = true

[modules.session-supervisor.config]
node_id = "node-a"
control_url = "http://127.0.0.1:19080"
safepoint_interval_secs = 2

[modules.heartbeat-reporter]
enabled = true

[modules.heartbeat-reporter.config]
node_id = "node-a"
node_name = "Verify Node A"
advertise_endpoint = "tunnel://node-a"
zone = "AZ-Compute-A"
capability_tags = ["Process", "Git-Sync", "CPU-8"]
max_slots = 8
control_url = "http://127.0.0.1:19080"
interval_secs = 2
auto_register = true
workspace_root = "./data/workspaces/node-a"

[modules.agent-rpc]
enabled = true

[modules.agent-rpc.config]
listen_addr = "127.0.0.1:0"
update_state_dir = "./data/updates/node-a"
control_url = "http://127.0.0.1:19080"
node_id = "node-a"

[messaging]
default_queue_capacity = 128
per_shard_capacity = 64
publish_when_full = "reject"

[shutdown]
grace_period_secs = 30
EOF

cat > "${PKG_DIR}/config/agent-node-b.toml" <<'EOF'
[application]
name = "taskflow-agent"

[initiators.git-workspace]
enabled = true

[initiators.git-workspace.config]
workspace_root = "./data/workspaces/node-b"
git_user_name = "TaskFlow Agent B"
git_user_email = "taskflow-agent-b@localhost"

[modules.session-supervisor]
enabled = true

[modules.session-supervisor.config]
node_id = "node-b"
control_url = "http://127.0.0.1:19080"
safepoint_interval_secs = 2

[modules.heartbeat-reporter]
enabled = true

[modules.heartbeat-reporter.config]
node_id = "node-b"
node_name = "Verify Node B"
advertise_endpoint = "tunnel://node-b"
zone = "AZ-Compute-B"
capability_tags = ["Process", "Git-Sync", "CPU-8"]
max_slots = 8
control_url = "http://127.0.0.1:19080"
interval_secs = 2
auto_register = true
workspace_root = "./data/workspaces/node-b"

[modules.agent-rpc]
enabled = true

[modules.agent-rpc.config]
listen_addr = "127.0.0.1:0"
update_state_dir = "./data/updates/node-b"
control_url = "http://127.0.0.1:19080"
node_id = "node-b"

[messaging]
default_queue_capacity = 128
per_shard_capacity = 64
publish_when_full = "reject"

[shutdown]
grace_period_secs = 30
EOF

cat > "${PKG_DIR}/scripts/demo-worker.sh" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail

mkdir -p artifacts .taskflow
echo "epoch=${TASKFLOW_EPOCH:-1} at=$(date -u +%Y-%m-%dT%H:%M:%SZ)" >> artifacts/lineage.txt

PROGRESS="${DEMO_PROGRESS:-40}"
STAGE="working_epoch_${TASKFLOW_EPOCH:-1}"

flush_state() {
  local now
  now="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  cat > .taskflow/state.json.tmp <<STATEOF
{
  "schema_version": "1.0",
  "task_id": "${TASKFLOW_TASK_ID:-unknown}",
  "epoch": ${TASKFLOW_EPOCH:-1},
  "state_seq": 1,
  "stage_name": "${STAGE}",
  "progress_pct": ${PROGRESS},
  "session_cursor": {"epoch_seen": ${TASKFLOW_EPOCH:-1}, "flushed_at": "${now}"},
  "context_variables": {"mode": "verify-bundle"},
  "saved_at": "${now}"
}
STATEOF
  mv .taskflow/state.json.tmp .taskflow/state.json
}

flush_state

trap 'flush_state' USR1
trap 'flush_state; exit 0' TERM INT

while true; do
  sleep 1
done
EOF

cat > "${PKG_DIR}/scripts/start-cluster.sh" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail

unset http_proxy https_proxy HTTP_PROXY HTTPS_PROXY ALL_PROXY all_proxy || true

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT_DIR}"

mkdir -p \
  "${ROOT_DIR}/data/logs" \
  "${ROOT_DIR}/data/pids" \
  "${ROOT_DIR}/data/git-repos" \
  "${ROOT_DIR}/data/workspaces/node-a" \
  "${ROOT_DIR}/data/workspaces/node-b"

is_running() {
  local pid_file="$1"
  if [[ -f "${pid_file}" ]]; then
    local pid
    pid="$(cat "${pid_file}")"
    if [[ -n "${pid}" ]] && kill -0 "${pid}" 2>/dev/null; then
      return 0
    fi
  fi
  return 1
}

for svc in control agent-node-a agent-node-b; do
  if is_running "${ROOT_DIR}/data/pids/${svc}.pid"; then
    echo "Service '${svc}' appears to be running already (PID $(cat "${ROOT_DIR}/data/pids/${svc}.pid"))." >&2
    echo "Run ./scripts/stop-cluster.sh first before starting again." >&2
    exit 1
  fi
done

DEMO_REPO="${ROOT_DIR}/data/demo-repo.git"
if [[ ! -d "${DEMO_REPO}/objects" ]]; then
  echo "Initializing bare demo Git repository at ${DEMO_REPO}..."
  TMP_SEED="$(mktemp -d)"
  git init --bare "${DEMO_REPO}" >/dev/null
  git -C "${DEMO_REPO}" symbolic-ref HEAD refs/heads/main
  git -C "${TMP_SEED}" init >/dev/null
  git -C "${TMP_SEED}" checkout -b main >/dev/null 2>&1 || git -C "${TMP_SEED}" checkout -B main >/dev/null
  cat > "${TMP_SEED}/README.md" <<'SEEDEOF'
# TaskFlow Verify Demo Workspace
Initial seed repository for verification bundle.
SEEDEOF
  git -C "${TMP_SEED}" add README.md
  git -C "${TMP_SEED}" -c user.name="TaskFlow Verify" -c user.email="verify@taskflow.local" commit -m "init main" >/dev/null
  git -C "${TMP_SEED}" remote add origin "${DEMO_REPO}"
  git -C "${TMP_SEED}" push -u origin main >/dev/null 2>&1
  rm -rf "${TMP_SEED}"
fi

echo "Starting taskflow-control on 0.0.0.0:19080..."
RUST_LOG="${RUST_LOG:-info,taskflow_control=info,modorch=info}" \
  "${ROOT_DIR}/bin/taskflow-control" --config config/control.toml \
  >"${ROOT_DIR}/data/logs/control.log" 2>&1 &
CTRL_PID=$!
echo "${CTRL_PID}" > "${ROOT_DIR}/data/pids/control.pid"

control_ready=0
for _ in $(seq 1 80); do
  if ! kill -0 "${CTRL_PID}" 2>/dev/null; then
    break
  fi
  if curl --noproxy '*' -sf "http://127.0.0.1:19080/healthz" >/dev/null 2>&1; then
    control_ready=1
    break
  fi
  sleep 0.25
done
if [[ "${control_ready}" -ne 1 ]]; then
  echo "ERROR: taskflow-control failed to become ready within 20s. Tail of control.log:" >&2
  tail -n 40 "${ROOT_DIR}/data/logs/control.log" >&2 || true
  "${ROOT_DIR}/scripts/stop-cluster.sh" || true
  exit 1
fi

echo "Starting taskflow-agent node-a (tunnel-only)..."
RUST_LOG="${RUST_LOG:-info,taskflow_agent=info,modorch=info}" \
  "${ROOT_DIR}/bin/taskflow-agent" --config config/agent-node-a.toml \
  >"${ROOT_DIR}/data/logs/agent-node-a.log" 2>&1 &
AGENT_A_PID=$!
echo "${AGENT_A_PID}" > "${ROOT_DIR}/data/pids/agent-node-a.pid"

echo "Starting taskflow-agent node-b (tunnel-only)..."
RUST_LOG="${RUST_LOG:-info,taskflow_agent=info,modorch=info}" \
  "${ROOT_DIR}/bin/taskflow-agent" --config config/agent-node-b.toml \
  >"${ROOT_DIR}/data/logs/agent-node-b.log" 2>&1 &
AGENT_B_PID=$!
echo "${AGENT_B_PID}" > "${ROOT_DIR}/data/pids/agent-node-b.pid"

nodes_ready=0
for _ in $(seq 1 80); do
  if ! kill -0 "${AGENT_A_PID}" 2>/dev/null || ! kill -0 "${AGENT_B_PID}" 2>/dev/null; then
    break
  fi
  nodes_json="$(curl --noproxy '*' -sf "http://127.0.0.1:19080/api/v1/nodes" || echo "[]")"
  if python3 - "${nodes_json}" <<'PYEOF'
import json, sys
nodes = json.loads(sys.argv[1])
by_id = {n["node_id"]: n for n in nodes}
ok = all(
    nid in by_id
    and by_id[nid]["admin_status"] == "ONLINE"
    and by_id[nid]["health_status"] == "HEALTHY"
    and by_id[nid].get("tunnel_connected") is True
    for nid in ("node-a", "node-b")
)
sys.exit(0 if ok else 1)
PYEOF
  then
    nodes_ready=1
    break
  fi
  sleep 0.25
done

if [[ "${nodes_ready}" -ne 1 ]]; then
  echo "ERROR: node-a and node-b did not reach ONLINE/HEALTHY with tunnel connected within 20s." >&2
  tail -n 30 "${ROOT_DIR}/data/logs/agent-node-a.log" >&2 || true
  tail -n 30 "${ROOT_DIR}/data/logs/agent-node-b.log" >&2 || true
  "${ROOT_DIR}/scripts/stop-cluster.sh" || true
  exit 1
fi

echo ""
echo "================================================================="
echo " TaskFlow v2.0 Verification Cluster Started"
echo "================================================================="
echo " Web Console   : http://127.0.0.1:19080/"
echo " Control API   : http://127.0.0.1:19080/api/v1/overview"
echo " Nodes         : node-a (tunnel://node-a), node-b (tunnel://node-b) [ONLINE/HEALTHY/TUNNEL]"
echo " Demo Git Repo : ${DEMO_REPO}"
echo " Logs          : ${ROOT_DIR}/data/logs/{control,agent-node-a,agent-node-b}.log"
echo "-----------------------------------------------------------------"
echo " Next steps:"
echo "   ./scripts/smoke-verify.sh   # Run 10 automated API & migration checks"
echo "   ./scripts/stop-cluster.sh   # Gracefully stop all daemons"
echo "================================================================="
EOF

cat > "${PKG_DIR}/scripts/stop-cluster.sh" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PID_DIR="${ROOT_DIR}/data/pids"

stop_service() {
  local name="$1"
  local pid_file="${PID_DIR}/${name}.pid"
  if [[ ! -f "${pid_file}" ]]; then
    echo "[stop] ${name}: no pid file"
    return 0
  fi
  local pid
  pid="$(cat "${pid_file}")"
  if [[ -z "${pid}" ]] || ! kill -0 "${pid}" 2>/dev/null; then
    echo "[stop] ${name}: not running (stale pid ${pid})"
    rm -f "${pid_file}"
    return 0
  fi

  echo "[stop] Sending SIGTERM to ${name} (PID ${pid})..."
  kill -TERM "${pid}" 2>/dev/null || true

  local exited=0
  for _ in $(seq 1 60); do
    if ! kill -0 "${pid}" 2>/dev/null; then
      exited=1
      break
    fi
    sleep 0.25
  done

  if [[ "${exited}" -ne 1 ]]; then
    echo "[stop] ${name} (PID ${pid}) did not exit within 15s; sending SIGKILL..." >&2
    kill -KILL "${pid}" 2>/dev/null || true
    sleep 0.25
  fi
  rm -f "${pid_file}"
  echo "[stop] ${name}: stopped"
}

stop_service "agent-node-a"
stop_service "agent-node-b"
stop_service "control"
EOF

cat > "${PKG_DIR}/scripts/smoke-verify.sh" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail

unset http_proxy https_proxy HTTP_PROXY HTTPS_PROXY ALL_PROXY all_proxy || true

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CONTROL_URL="${TASKFLOW_CONTROL_URL:-http://127.0.0.1:19080}"
GIT_REPOS_DIR="${ROOT_DIR}/data/git-repos"
RUN_TAG="$(date +%s)-$$"

pass() {
  echo "[PASS] $1"
}

fail() {
  echo "[FAIL] $1" >&2
  exit 1
}

http_get() {
  curl --noproxy '*' -sf "${CONTROL_URL}$1"
}

http_req() {
  local method="$1"
  local path="$2"
  local body="${3:-}"
  shift 3 || true
  if [[ -n "${body}" ]]; then
    curl --noproxy '*' -s -w $'\n%{http_code}' -X "${method}" \
      -H "Content-Type: application/json" "$@" \
      -d "${body}" "${CONTROL_URL}${path}"
  else
    curl --noproxy '*' -s -w $'\n%{http_code}' -X "${method}" "$@" "${CONTROL_URL}${path}"
  fi
}

split_status() {
  local raw="$1"
  HTTP_CODE="${raw##*$'\n'}"
  HTTP_BODY="${raw%$'\n'*}"
}

# 1. Control health & Embedded Offline Web UI assets (no external frontend dir required)
[[ ! -d "${ROOT_DIR}/frontend" ]] || fail "1. unexpected external frontend directory present"
health_json="$(http_get "/healthz")" || fail "1. control /healthz endpoint unreachable"
ov_ready_json="$(http_get "/api/v1/overview")" || fail "1. /api/v1/overview unreachable"
python3 - "${health_json}" "${ov_ready_json}" <<'PYEOF' || fail "1. health status/runtime.ready check failed"
import json, sys
h = json.loads(sys.argv[1])
ov = json.loads(sys.argv[2])
assert h["status"] == "ok", h
assert ov["runtime"]["ready"] is True, ov
PYEOF
ui_html="$(curl --noproxy '*' -sf "${CONTROL_URL}/")" || fail "1. Embedded Web UI root unreachable"
grep -q "TaskFlow" <<< "${ui_html}" || fail "1. Web UI HTML missing expected title"
grep -q "./vendor/tailwindcss.js" <<< "${ui_html}" || fail "1. Web UI HTML missing offline tailwindcss reference"
if grep -qE "cdn\.tailwindcss\.com|modorch|AuthoritativeTaskState|api-url-input" <<< "${ui_html}"; then
  fail "1. Web UI HTML still contains external CDN or non-project debug info"
fi
for asset in "/src/api.js" "/src/app.js" "/src/styles.css" "/vendor/tailwindcss.js" "/vendor/chart.umd.min.js"; do
  curl --noproxy '*' -sf "${CONTROL_URL}${asset}" >/dev/null || fail "1. Embedded asset ${asset} unreachable"
done
pass "1. Control /healthz (ok), runtime.ready=true & embedded offline Web UI assets served (6/6)"

# 2. Nodes ONLINE/HEALTHY & Overview schedulable_nodes >= 2
nodes_json="$(http_get "/api/v1/nodes")"
ov_json="$(http_get "/api/v1/overview")"
python3 - "${nodes_json}" "${ov_json}" <<'PYEOF' || fail "2. nodes/overview validation failed"
import json, sys
nodes = json.loads(sys.argv[1])
ov = json.loads(sys.argv[2])
by_id = {n["node_id"]: n for n in nodes}
for nid in ("node-a", "node-b"):
    assert by_id[nid]["admin_status"] == "ONLINE", by_id[nid]
    assert by_id[nid]["health_status"] == "HEALTHY", by_id[nid]
    assert by_id[nid].get("tunnel_connected") is True, by_id[nid]
    hi = by_id[nid].get("host_info") or {}
    assert hi.get("os_family"), by_id[nid]
    assert int(hi.get("cpu_cores") or 0) >= 1, by_id[nid]
    assert hi.get("agent_version"), by_id[nid]
assert ov["schedulable_nodes"] >= 2, ov
PYEOF
pass "2. Nodes node-a/node-b ONLINE+HEALTHY & schedulable_nodes >= 2"

# 3. Idempotent POST /api/v1/workspaces -> WorkTask -> TaskItem -> dispatch to node-a (epoch=1)
DEMO_ID="WS-VERIFY-${RUN_TAG}"
CREATE_PAYLOAD="$(python3 - "${DEMO_ID}" <<'PYEOF'
import json, sys
print(json.dumps({
    "workspace_id": sys.argv[1],
    "name": "Verify v2.0 Workspace",
    "owner_group": "verify",
    "common_goal": "Verify v2.0 workspace lifecycle, builtin git & live migration",
    "retention_policy": {"mode": "GOAL_DECLARED_FILES", "allow_globs": ["artifacts/**"]},
    "git_source": {"source": "BUILTIN_MANAGED", "base_ref": "main"},
    "priority": "P0",
    "required_slots": 1,
    "disk_quota_mb": 256,
    "affinity_tags": ["Process"],
}))
PYEOF
)"

split_status "$(http_req POST "/api/v1/workspaces" "${CREATE_PAYLOAD}" -H "X-Request-Id: verify-req-${RUN_TAG}")"
[[ "${HTTP_CODE}" == "200" || "${HTTP_CODE}" == "201" ]] || fail "3. create workspace returned ${HTTP_CODE}: ${HTTP_BODY}"
CREATE_FIRST="${HTTP_BODY}"

split_status "$(http_req POST "/api/v1/workspaces" "${CREATE_PAYLOAD}" -H "X-Request-Id: verify-req-${RUN_TAG}")"
[[ "${HTTP_CODE}" == "200" || "${HTTP_CODE}" == "201" ]] || fail "3. idempotent replay returned ${HTTP_CODE}: ${HTTP_BODY}"
python3 - "${CREATE_FIRST}" "${HTTP_BODY}" "${DEMO_ID}" <<'PYEOF' || fail "3. idempotency replay mismatch"
import json, sys
a, b = json.loads(sys.argv[1]), json.loads(sys.argv[2])
assert a["workspace_id"] == b["workspace_id"] == sys.argv[3], (a, b)
PYEOF

split_status "$(http_req POST "/api/v1/workspaces/${DEMO_ID}/tasks" '{"name":"Verify Stage 1","goal_description":"Long session smoke","priority":"P0"}')"
[[ "${HTTP_CODE}" == "200" || "${HTTP_CODE}" == "201" ]] || fail "3. create work_task returned ${HTTP_CODE}: ${HTTP_BODY}"
STAGE_ID="$(python3 - "${HTTP_BODY}" <<'PYEOF'
import json, sys
print(json.loads(sys.argv[1])["task_id"])
PYEOF
)"

ITEM_PAYLOAD="$(python3 - "${ROOT_DIR}/scripts/demo-worker.sh" <<'PYEOF'
import json, sys
print(json.dumps({
    "name": "Demo Long Worker",
    "driver_mode": "PTY_CONSOLE",
    "exec_command": f"exec \"{sys.argv[1]}\"",
    "env_overrides": {"DEMO_PROGRESS": "40"},
    "resumable": True,
    "cross_platform": True,
}))
PYEOF
)"
split_status "$(http_req POST "/api/v1/workspaces/${DEMO_ID}/tasks/${STAGE_ID}/items" "${ITEM_PAYLOAD}")"
[[ "${HTTP_CODE}" == "200" || "${HTTP_CODE}" == "201" ]] || fail "3. create task_item returned ${HTTP_CODE}: ${HTTP_BODY}"

split_status "$(http_req POST "/api/v1/workspaces/${DEMO_ID}/migrate" '{"target_node_id":"node-a","mode":"LIVE_CHECKPOINT","operator":"verify","reason":"initial dispatch","force_takeover":false}')"
[[ "${HTTP_CODE}" == "200" || "${HTTP_CODE}" == "201" || "${HTTP_CODE}" == "202" ]] || fail "3. initial migrate returned ${HTTP_CODE}: ${HTTP_BODY}"

TOKEN_E1=""
for _ in $(seq 1 60); do
  d_json="$(http_get "/api/v1/workspaces/${DEMO_ID}")"
  TOKEN_E1="$(python3 - "${d_json}" <<'PYEOF' || true
import json, sys
w = json.loads(sys.argv[1])["workspace"]
if w["status"] == "ACTIVE" and w["current_epoch"] == 1 and w.get("instance_token"):
    print(w["instance_token"])
PYEOF
)"
  if [[ -n "${TOKEN_E1}" ]]; then
    break
  fi
  sleep 0.25
done
[[ -n "${TOKEN_E1}" ]] || fail "3. ${DEMO_ID} did not reach ACTIVE at epoch=1"
git --git-dir="${GIT_REPOS_DIR}/${DEMO_ID}.git" show-ref | grep -q "refs/heads/ws/${DEMO_ID}/epoch-1" \
  || fail "3. Builtin Git ref refs/heads/ws/${DEMO_ID}/epoch-1 missing"
pass "3. Idempotent workspace creation & initial dispatch to node-a (epoch=1, builtin git ref created)"

# 4. PAUSE -> wait async quiesce -> RESUME (optimistic lock)
PAUSE_VER="$(python3 - "$(http_get "/api/v1/workspaces/${DEMO_ID}")" <<'PYEOF'
import json, sys
print(json.loads(sys.argv[1])["workspace"]["version"])
PYEOF
)"
split_status "$(http_req POST "/api/v1/workspaces/${DEMO_ID}/actions" "{\"action\":\"PAUSE\",\"expected_version\":${PAUSE_VER},\"reason\":\"verify pause\"}")"
[[ "${HTTP_CODE}" == "200" ]] || fail "4. PAUSE failed (${HTTP_CODE}): ${HTTP_BODY}"
PAUSED_VER="$(python3 - "${HTTP_BODY}" <<'PYEOF' || fail "4. PAUSE status not PAUSED"
import json, sys
w = json.loads(sys.argv[1])
assert w["status"] == "PAUSED", w
print(w["version"])
PYEOF
)"

LATEST_VER="${PAUSED_VER}"
for _ in $(seq 1 40); do
  cur_ver="$(python3 - "$(http_get "/api/v1/workspaces/${DEMO_ID}")" <<'PYEOF'
import json, sys
print(json.loads(sys.argv[1])["workspace"]["version"])
PYEOF
)"
  if (( cur_ver > PAUSED_VER )); then
    LATEST_VER="${cur_ver}"
    break
  fi
  sleep 0.15
done

split_status "$(http_req POST "/api/v1/workspaces/${DEMO_ID}/actions" "{\"action\":\"RESUME\",\"expected_version\":${LATEST_VER},\"reason\":\"verify resume\"}")"
[[ "${HTTP_CODE}" == "200" ]] || fail "4. RESUME failed (${HTTP_CODE}): ${HTTP_BODY}"
python3 - "${HTTP_BODY}" <<'PYEOF' || fail "4. RESUME status not ACTIVE"
import json, sys
w = json.loads(sys.argv[1])
assert w["status"] == "ACTIVE", w
PYEOF
sleep 1.2
pass "4. PAUSE -> async quiesce -> RESUME (optimistic lock OK)"

# 5. LIVE_CHECKPOINT migration node-a -> node-b (epoch=2, context retained)
split_status "$(http_req POST "/api/v1/workspaces/${DEMO_ID}/migrate" '{"target_node_id":"node-b","mode":"LIVE_CHECKPOINT","operator":"verify","reason":"verify live migration","force_takeover":false}')"
[[ "${HTTP_CODE}" == "200" || "${HTTP_CODE}" == "201" || "${HTTP_CODE}" == "202" ]] || fail "5. migrate POST failed (${HTTP_CODE}): ${HTTP_BODY}"
ORDER_LIVE="$(python3 - "${HTTP_BODY}" <<'PYEOF'
import json, sys
print(json.loads(sys.argv[1])["order_id"])
PYEOF
)"

FINAL_SHA=""
for _ in $(seq 1 80); do
  ord_json="$(http_get "/api/v1/migrations/${ORDER_LIVE}")"
  FINAL_SHA="$(python3 - "${ord_json}" <<'PYEOF' || true
import json, sys
o = json.loads(sys.argv[1])
if o["phase"] == "SUCCEEDED":
    b = o.get("base_commit_sha") or ""
    f = o.get("final_commit_sha") or ""
    assert len(b) == 40 and len(f) == 40, o
    print(f)
PYEOF
)"
  if [[ -n "${FINAL_SHA}" ]]; then
    break
  fi
  sleep 0.25
done
[[ -n "${FINAL_SHA}" ]] || fail "5. LIVE_CHECKPOINT migration ${ORDER_LIVE} did not reach SUCCEEDED with 40-char SHAs"

ws_after_live="$(http_get "/api/v1/workspaces/${DEMO_ID}")"
python3 - "${ws_after_live}" <<'PYEOF' || fail "5. workspace after LIVE_CHECKPOINT not ACTIVE on node-b epoch=2"
import json, sys
w = json.loads(sys.argv[1])["workspace"]
assert w["status"] == "ACTIVE", w
assert w["assigned_node_id"] == "node-b", w
assert w["current_epoch"] == 2, w
PYEOF
git --git-dir="${GIT_REPOS_DIR}/${DEMO_ID}.git" show-ref | grep -q "refs/heads/ws/${DEMO_ID}/epoch-2" \
  || fail "5. Builtin Git ref refs/heads/ws/${DEMO_ID}/epoch-2 missing"

ctx_json="$(http_get "/api/v1/workspaces/${DEMO_ID}/context?file=artifacts/lineage.txt")"
python3 - "${ctx_json}" <<'PYEOF' || fail "5. context artifacts/lineage.txt missing epoch=1"
import json, sys
c = json.loads(sys.argv[1])
assert "epoch=1" in (c.get("selected_file_content") or ""), c
PYEOF
pass "5. LIVE_CHECKPOINT migration node-a -> node-b SUCCEEDED (epoch=2, context artifacts/lineage.txt preserved)"

# 6. Stale epoch=1 fencing (409 ERR_EPOCH_FENCED)
DUMMY_SHA="0123456789abcdef0123456789abcdef01234567"
DUMMY_DIGEST="0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
split_status "$(http_req POST "/internal/v1/workspaces/${DEMO_ID}/states" "{\"epoch\":1,\"context_revision\":999,\"instance_token\":\"${TOKEN_E1}\",\"git_branch\":\"ws/${DEMO_ID}/epoch-1\",\"git_commit_sha\":\"${DUMMY_SHA}\",\"context_digest_sha256\":\"${DUMMY_DIGEST}\",\"committed_by_node\":\"node-a\",\"commit_reason\":\"PERIODIC_SAFEPOINT\"}")"
[[ "${HTTP_CODE}" == "409" ]] || fail "6. stale epoch state commit expected 409, got ${HTTP_CODE}: ${HTTP_BODY}"
grep -q "ERR_EPOCH_FENCED" <<< "${HTTP_BODY}" || fail "6. 409 response missing ERR_EPOCH_FENCED: ${HTTP_BODY}"
pass "6. Stale epoch=1 state commit rejected with HTTP 409 ERR_EPOCH_FENCED"

# 7. Unbind to pool -> re-dispatch to node-a (epoch >= 3)
split_status "$(http_req POST "/api/v1/workspaces/${DEMO_ID}/migrate" '{"target_node_id":null,"mode":"LIVE_CHECKPOINT","operator":"verify","reason":"verify unbind","force_takeover":false}')"
[[ "${HTTP_CODE}" == "200" || "${HTTP_CODE}" == "201" || "${HTTP_CODE}" == "202" ]] || fail "7. unbind migrate POST failed (${HTTP_CODE}): ${HTTP_BODY}"
ORDER_UNBIND="$(python3 - "${HTTP_BODY}" <<'PYEOF'
import json, sys
print(json.loads(sys.argv[1])["order_id"])
PYEOF
)"
for _ in $(seq 1 80); do
  if python3 - "$(http_get "/api/v1/migrations/${ORDER_UNBIND}")" <<'PYEOF' >/dev/null 2>&1; then break; fi
import json, sys
assert json.loads(sys.argv[1])["phase"] == "SUCCEEDED"
PYEOF
  sleep 0.25
done
python3 - "$(http_get "/api/v1/workspaces/${DEMO_ID}")" <<'PYEOF' || fail "7. workspace after unbind not UNBOUND"
import json, sys
assert json.loads(sys.argv[1])["workspace"]["status"] == "UNBOUND"
PYEOF

split_status "$(http_req POST "/api/v1/workspaces/${DEMO_ID}/migrate" '{"target_node_id":"node-a","mode":"LIVE_CHECKPOINT","operator":"verify","reason":"rebind to node-a","force_takeover":false}')"
[[ "${HTTP_CODE}" == "200" || "${HTTP_CODE}" == "201" || "${HTTP_CODE}" == "202" ]] || fail "7. rebind migrate POST failed (${HTTP_CODE}): ${HTTP_BODY}"
ORDER_REBIND="$(python3 - "${HTTP_BODY}" <<'PYEOF'
import json, sys
print(json.loads(sys.argv[1])["order_id"])
PYEOF
)"
for _ in $(seq 1 80); do
  if python3 - "$(http_get "/api/v1/migrations/${ORDER_REBIND}")" <<'PYEOF' >/dev/null 2>&1; then break; fi
import json, sys
assert json.loads(sys.argv[1])["phase"] == "SUCCEEDED"
PYEOF
  sleep 0.25
done
python3 - "$(http_get "/api/v1/workspaces/${DEMO_ID}")" <<'PYEOF' || fail "7. workspace after rebind not ACTIVE on node-a"
import json, sys
w = json.loads(sys.argv[1])["workspace"]
assert w["status"] == "ACTIVE" and w["assigned_node_id"] == "node-a" and w["current_epoch"] >= 3, w
PYEOF
pass "7. UNBIND to pool -> rebind to node-a SUCCEEDED"

# 8. Large stdout (>128KB) + exit 0 -> COMPLETED 100%
STDOUT_ID="WS-STDOUT-${RUN_TAG}"
split_status "$(http_req POST "/api/v1/workspaces" "{\"workspace_id\":\"${STDOUT_ID}\",\"name\":\"Verify Large Stdout\",\"common_goal\":\"stdout test\",\"git_source\":{\"source\":\"BUILTIN_MANAGED\",\"base_ref\":\"main\"}}")"
[[ "${HTTP_CODE}" == "200" || "${HTTP_CODE}" == "201" ]] || fail "8. create stdout workspace failed (${HTTP_CODE}): ${HTTP_BODY}"
split_status "$(http_req POST "/api/v1/workspaces/${STDOUT_ID}/tasks" '{"name":"Stdout Stage","priority":"P1"}')"
ST_STDOUT="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["task_id"])' "${HTTP_BODY}")"
STDOUT_ITEM="$(python3 - <<'PYEOF'
import json
cmd = 'i=0; while [ $i -lt 2500 ]; do echo "verify-stdout-line-0123456789abcdef0123456789abcdef-$i"; i=$((i+1)); done; exit 0'
print(json.dumps({"name":"Large Stdout Item","driver_mode":"PTY_CONSOLE","exec_command":cmd,"resumable":False,"cross_platform":True}))
PYEOF
)"
split_status "$(http_req POST "/api/v1/workspaces/${STDOUT_ID}/tasks/${ST_STDOUT}/items" "${STDOUT_ITEM}")"
[[ "${HTTP_CODE}" == "200" || "${HTTP_CODE}" == "201" ]] || fail "8. create stdout item failed"
http_req POST "/api/v1/workspaces/${STDOUT_ID}/migrate" '{"target_node_id":"node-b","mode":"LIVE_CHECKPOINT","operator":"verify","reason":"stdout","force_takeover":false}' >/dev/null

stdout_done=0
for _ in $(seq 1 80); do
  if python3 - "$(http_get "/api/v1/workspaces/${STDOUT_ID}")" <<'PYEOF' >/dev/null 2>&1
import json, sys
d = json.loads(sys.argv[1])
assert d["workspace"]["status"] == "COMPLETED" and d["tasks"][0]["progress_pct"] == 100
PYEOF
  then
    stdout_done=1
    break
  fi
  sleep 0.25
done
[[ "${stdout_done}" -eq 1 ]] || fail "8. large stdout workspace did not reach COMPLETED 100%"
pass "8. Large stdout (>128KB) + exit 0 completed without pipe deadlock (COMPLETED 100%)"

# 9. Exit 2 failing item -> BLOCKED/FAILED & node-a OFFLINE -> graceful PAUSED, then restore ONLINE
FAIL_ID="WS-FAIL-${RUN_TAG}"
split_status "$(http_req POST "/api/v1/workspaces" "{\"workspace_id\":\"${FAIL_ID}\",\"name\":\"Verify Exit 2 Fail\",\"common_goal\":\"fail test\",\"git_source\":{\"source\":\"BUILTIN_MANAGED\",\"base_ref\":\"main\"}}")"
split_status "$(http_req POST "/api/v1/workspaces/${FAIL_ID}/tasks" '{"name":"Fail Stage","priority":"P2"}')"
ST_FAIL="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["task_id"])' "${HTTP_BODY}")"
http_req POST "/api/v1/workspaces/${FAIL_ID}/tasks/${ST_FAIL}/items" '{"name":"Exit 2","driver_mode":"PTY_CONSOLE","exec_command":"echo verify_fail >&2; exit 2","resumable":false,"cross_platform":true}' >/dev/null
http_req POST "/api/v1/workspaces/${FAIL_ID}/migrate" '{"target_node_id":"node-b","mode":"LIVE_CHECKPOINT","operator":"verify","reason":"fail check","force_takeover":false}' >/dev/null

fail_ok=0
for _ in $(seq 1 80); do
  if python3 - "$(http_get "/api/v1/workspaces/${FAIL_ID}")" <<'PYEOF' >/dev/null 2>&1
import json, sys
d = json.loads(sys.argv[1])
assert d["workspace"]["status"] == "BLOCKED" and d["items"][0]["status"] == "FAILED"
PYEOF
  then
    fail_ok=1
    break
  fi
  sleep 0.25
done
[[ "${fail_ok}" -eq 1 ]] || fail "9. failing workspace item did not transition to BLOCKED/FAILED"

sleep 1.0
split_status "$(http_req PATCH "/api/v1/nodes/node-a" '{"admin_status":"OFFLINE"}')"
[[ "${HTTP_CODE}" == "200" ]] || fail "9. PATCH node-a OFFLINE failed (${HTTP_CODE}): ${HTTP_BODY}"

offline_paused=0
for _ in $(seq 1 80); do
  if python3 - "$(http_get "/api/v1/workspaces/${DEMO_ID}")" <<'PYEOF' >/dev/null 2>&1
import json, sys
assert json.loads(sys.argv[1])["workspace"]["status"] == "PAUSED"
PYEOF
  then
    offline_paused=1
    break
  fi
  sleep 0.2
done
[[ "${offline_paused}" -eq 1 ]] || fail "9. ${DEMO_ID} was not gracefully PAUSED on node-a OFFLINE"

split_status "$(http_req PATCH "/api/v1/nodes/node-a" '{"admin_status":"ONLINE"}')"
[[ "${HTTP_CODE}" == "200" ]] || fail "9. restore node-a ONLINE failed (${HTTP_CODE}): ${HTTP_BODY}"
pass "9. Exit-2 failing item -> BLOCKED/FAILED & Node OFFLINE gracefully quiesced workspace to PAUSED"

echo ""
echo "ALL 9 VERIFICATION CHECKS PASSED SUCCESSFULLY!"
EOF

chmod +x \
  "${PKG_DIR}/scripts/demo-worker.sh" \
  "${PKG_DIR}/scripts/start-cluster.sh" \
  "${PKG_DIR}/scripts/stop-cluster.sh" \
  "${PKG_DIR}/scripts/smoke-verify.sh"

cat > "${PKG_DIR}/README_VERIFY.md" <<'EOF'
# TaskFlow v__VERSION__ 独立部署与验证包 (Linux x86_64)

本压缩包已预编译 Release 版 `taskflow-control` 与 `taskflow-agent` 二进制、前端静态控制台、本地双节点示例配置及全流程自动化冒烟脚本，无需在目标机配置 Rust 工具链即可完成开箱验收。

## 目录结构

```text
__PKG_NAME__/
├── bin/
│   ├── taskflow-control          # 控制面守护进程 (监听 0.0.0.0:19080，已编译内嵌离线 Web UI)
│   └── taskflow-agent            # 计算节点代理 (tunnel://node-a, tunnel://node-b)
├── config/
│   ├── control.toml              # SQLite ./data/taskflow.db + HTTP :19080 (enable_ui = true)
│   ├── agent-node-a.toml         # 节点 A 配置 (node-a)
│   └── agent-node-b.toml         # 节点 B 配置 (node-b)
├── docs/
│   └── DEPLOYMENT.md             # 完整使用与生产部署指南（含 systemd/TOML/API/排障）
├── scripts/
│   ├── install-control.sh        # 控制面一键部署脚本（支持 systemd/手动与 ~/.taskflow/control 数据分离）
│   ├── install-agent.sh          # 计算节点一键部署脚本（支持内网从 Control 拉取与 systemd 托管）
│   ├── start-cluster.sh          # 初始化 demo-repo.git 并启动控制面 + 双 Agent
│   ├── smoke-verify.sh           # 执行 9 项自动化 v2.0 Workspace API / 迁移 / 围栏 / 异常处理验收
│   ├── stop-cluster.sh           # 发送 SIGTERM 触发 modorch 受检优雅停机
│   └── demo-worker.sh            # 支持 SIGUSR1 safepoint 刷新与谱系文件追加的示例任务脚本
├── MANIFEST.txt                  # 构建信息与包内文件 SHA256 校验清单
├── README.md                     # 项目总览与快速入门
└── README_VERIFY.md
```

## 运行环境要求

- Linux x86_64 (glibc 环境)
- 常见系统工具：`bash`、`curl`、`git`、`python3`、`sha256sum`
- 本地可用端口：`19080`（Agent 通过出站反向隧道连入 Control，不再监听对外业务端口）

## 快速验证步骤

### 1. 解压并校验完整性

```bash
sha256sum -c __PKG_NAME__.tar.gz.sha256
tar -xzf __PKG_NAME__.tar.gz
cd __PKG_NAME__
```

### 2. 一键启动演示集群

```bash
./scripts/start-cluster.sh
```

脚本会自动创建 `data/demo-repo.git` 裸仓库，启动 `taskflow-control` 与 `node-a` / `node-b` 两个代理并等待节点进入 `ONLINE` + `HEALTHY`。

### 3. 运行 9 项全自动冒烟验证

```bash
./scripts/smoke-verify.sh
```

验证覆盖：
1. 控制面 `/healthz` 与全局运行态就绪（`runtime.ready=true`），以及 Web UI HTML 托管
2. 双节点自动注册上线与 `/api/v1/overview` `schedulable_nodes >= 2`
3. `X-Request-Id` 幂等创建 v2.0 Workspace/WorkTask/TaskItem 与 `node-a` `epoch-1` 初始派发
4. `PAUSE` 无死锁返回 → 异步 Quiesce 版本推进 → `RESUME` 乐观锁恢复
5. `LIVE_CHECKPOINT` 跨节点热迁移（`node-a -> node-b`，`epoch-2`，通过 `/context` 验证 `artifacts/lineage.txt`）
6. 过期 `epoch=1` 状态提交返回 `409 ERR_EPOCH_FENCED` 双层围栏校验
7. `UNBIND` 释放回调度池并重新绑定回 `node-a`
8. 超大标准输出（>128KB）防管道死锁正常收口 `COMPLETED 100%`
9. 异常退出（`exit 2`）上报 `BLOCKED`/`FAILED`，以及节点 `OFFLINE` 优雅冻结运行中工作区为 `PAUSED`

### 4. Web 工作台人工巡检

浏览器访问 `http://127.0.0.1:19080/`：
- **监控总览**：核对可调度节点、各状态任务堆叠柱状图与迁移指标
- **任务进展**：切换看板/列表视图，测试创建任务、暂停、恢复与删除
- **节点拓扑与可视化迁移**：查看 `node-a` / `node-b` 槽位与任务拓扑并触发前端迁移
- **迁移工单与权威状态审计**：查看迁移耗时、`base_commit_sha` / `final_commit_sha` 与 `authoritative_task_states` 谱系

### 5. 优雅停止与重置环境

```bash
./scripts/stop-cluster.sh
# 如需彻底清空演示数据库、Git 仓库和日志：
rm -rf ./data
```
EOF

sed -i "s|__PKG_NAME__|${PKG_NAME}|g; s|__VERSION__|${VERSION}|g" "${PKG_DIR}/README_VERIFY.md"

echo "[4/5] Generating MANIFEST.txt..."
GIT_REV="$(git -C "${REPO_ROOT}" rev-parse --short HEAD 2>/dev/null || echo unknown)"
BUILD_TIME="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
{
  echo "package=${PKG_NAME}"
  echo "git_rev=${GIT_REV}"
  echo "built_at=${BUILD_TIME}"
  echo "platform=$(uname -sm)"
  echo ""
  echo "# SHA256 Checksums"
  (cd "${PKG_DIR}" && find . -type f ! -name 'MANIFEST.txt' | sort | xargs sha256sum)
} > "${PKG_DIR}/MANIFEST.txt"

echo "[5/5] Creating tarball and SHA256 checksum..."
tar -C "${DIST_DIR}" -czf "${TARBALL}" "${PKG_NAME}"
(cd "${DIST_DIR}" && sha256sum "${PKG_NAME}.tar.gz" > "${SHA_FILE}")

echo ""
echo "Done! Verification bundle artifacts:"
ls -lh "${TARBALL}" "${SHA_FILE}"
echo "Directory: ${PKG_DIR}"
