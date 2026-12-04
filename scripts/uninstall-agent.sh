#!/usr/bin/env bash
set -euo pipefail

INSTALL_DIR=""
DATA_DIR=""
TARGET_USER=""
CONTROL_URL=""
NODE_ID=""
DEREGISTER=0
PURGE_CONFIG=0
PURGE_ALL=0

usage() {
  cat <<'EOF'
Usage: uninstall-agent.sh [OPTIONS]

Safely uninstall TaskFlow Worker Agent (stops systemd service / PID, removes binaries
and start helper, optionally deregisters node from Control, and preserves data/config
unless --purge-config or --purge is passed).

Options:
  --install-dir <DIR>   Agent install dir (auto-detected if omitted)
  --data-dir <DIR>      Agent data dir (auto-detected from agent.toml or ~/.taskflow/agent)
  --user <USER>         Target user for home directory lookup (default: SUDO_USER or current user)
  --control-url <URL>   Control URL for --deregister (auto-read from agent.toml if omitted)
  --node-id <ID>        Node ID for --deregister (auto-read from agent.toml if omitted)
  --deregister          Delete node registration from Control via DELETE /api/v1/nodes/<node_id>
  --purge-config        Also remove config/agent.toml and empty install directory (keeps data dir)
  --purge               Remove install directory, config, AND persistent workspaces/logs/state
  -h, --help            Show this help
EOF
}

require_arg() {
  if [[ "$2" -lt 2 ]]; then
    echo "ERROR: option '$1' requires a value." >&2
    usage
    exit 1
  fi
}

abspath() {
  local p="$1"
  local base_home="${2:-${HOME:-}}"
  if [[ -n "${base_home}" ]]; then
    case "${p}" in
      "~") p="${base_home}" ;;
      "~/"*) p="${base_home}/${p#~/}" ;;
    esac
  fi
  if command -v python3 >/dev/null 2>&1; then
    python3 -c 'import os,sys; print(os.path.abspath(os.path.expanduser(sys.argv[1])))' "$p"
  elif command -v realpath >/dev/null 2>&1; then
    realpath -m "$p"
  else
    case "$p" in
      /*) printf '%s\n' "${p%/}" ;;
      *) printf '%s/%s\n' "$(pwd)" "${p%/}" ;;
    esac
  fi
}

toml_get_str() {
  local file="$1"
  local key="$2"
  [[ -f "${file}" ]] || return 0
  grep -E "^[[:space:]]*${key}[[:space:]]*=" "${file}" | head -n1 | sed -E 's/^[^"]*"([^"]*)".*/\1/' | sed 's/\\\\/\\/g; s/\\"/"/g' || true
}

safe_purge_path() {
  local target="${1%/}"
  local uhome="${2%/}"
  [[ -n "${target}" && "${target}" == /* ]] || return 1
  case "${target}" in
    ""|"/"|"/opt"|"/usr"|"/var"|"/etc"|"/tmp"|"/home"|"/root"|"/bin"|"/sbin"|"/lib"|"/lib64")
      return 1
      ;;
  esac
  if [[ -n "${uhome}" ]]; then
    case "${target}" in
      "${uhome}"|"${uhome}/.local"|"${uhome}/.taskflow")
        return 1
        ;;
    esac
  fi
  local slash_count
  slash_count="$(printf '%s' "${target}" | tr -cd '/' | wc -c)"
  (( slash_count >= 2 )) || return 1
  return 0
}

stop_process_pid() {
  local pid="$1"
  local label="$2"
  if [[ -z "${pid}" || ! "${pid}" =~ ^[0-9]+$ || "${pid}" == "$$" ]]; then
    return 0
  fi
  if kill -0 "${pid}" 2>/dev/null; then
    echo "[uninstall] Stopping ${label} (PID ${pid})..."
    kill "${pid}" 2>/dev/null || true
    for _ in $(seq 1 25); do
      kill -0 "${pid}" 2>/dev/null || break
      sleep 0.2
    done
    if kill -0 "${pid}" 2>/dev/null; then
      kill -9 "${pid}" 2>/dev/null || true
    fi
  fi
}

stop_pid_file() {
  local pf="$1"
  if [[ -f "${pf}" ]]; then
    local old_pid
    old_pid="$(tr -d ' \t\r\n' < "${pf}" 2>/dev/null || true)"
    stop_process_pid "${old_pid}" "taskflow-agent"
    rm -f "${pf}"
  fi
}

stop_exe_processes() {
  local target_bin="$1"
  [[ -n "${target_bin}" ]] || return 0
  local proc_dir exe_path pid
  for proc_dir in /proc/[0-9]*; do
    [[ -d "${proc_dir}" ]] || continue
    pid="${proc_dir#/proc/}"
    [[ "${pid}" == "$$" ]] && continue
    exe_path="$(readlink "${proc_dir}/exe" 2>/dev/null || true)"
    exe_path="${exe_path% (deleted)}"
    if [[ "${exe_path}" == "${target_bin}" ]]; then
      stop_process_pid "${pid}" "taskflow-agent"
    fi
  done
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --install-dir) require_arg "$1" "$#"; INSTALL_DIR="$2"; shift 2 ;;
    --data-dir) require_arg "$1" "$#"; DATA_DIR="$2"; shift 2 ;;
    --user) require_arg "$1" "$#"; TARGET_USER="$2"; shift 2 ;;
    --control-url) require_arg "$1" "$#"; CONTROL_URL="$2"; shift 2 ;;
    --node-id) require_arg "$1" "$#"; NODE_ID="$2"; shift 2 ;;
    --deregister) DEREGISTER=1; shift ;;
    --purge-config) PURGE_CONFIG=1; shift ;;
    --purge) PURGE_ALL=1; PURGE_CONFIG=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option: $1" >&2; usage; exit 1 ;;
  esac
done

RUN_USER="${TARGET_USER:-${SUDO_USER:-$(id -un)}}"
USER_HOME="$(getent passwd "${RUN_USER}" 2>/dev/null | cut -d: -f6 || true)"
if [[ -z "${USER_HOME}" ]]; then
  if [[ "${RUN_USER}" == "root" ]]; then
    USER_HOME="/root"
  else
    USER_HOME="${HOME:-/tmp}"
  fi
fi

UNIT_PATH="/etc/systemd/system/taskflow-agent.service"
if [[ -z "${INSTALL_DIR}" && -f "${UNIT_PATH}" ]]; then
  UNIT_WD="$(grep -E '^[[:space:]]*WorkingDirectory=' "${UNIT_PATH}" | head -n1 | cut -d= -f2- | xargs || true)"
  if [[ -n "${UNIT_WD}" ]]; then
    INSTALL_DIR="${UNIT_WD}"
  fi
fi
if [[ -z "${INSTALL_DIR}" ]]; then
  for cand in "/opt/taskflow-agent" "${USER_HOME}/.local/taskflow-agent"; do
    if [[ -f "${cand}/bin/taskflow-agent" || -f "${cand}/config/agent.toml" || -f "${cand}/start-agent.sh" ]]; then
      INSTALL_DIR="${cand}"
      break
    fi
  done
fi
if [[ -z "${INSTALL_DIR}" ]]; then
  if [[ "${EUID}" -eq 0 ]]; then
    INSTALL_DIR="/opt/taskflow-agent"
  else
    INSTALL_DIR="${USER_HOME}/.local/taskflow-agent"
  fi
fi
INSTALL_DIR="$(abspath "${INSTALL_DIR}" "${USER_HOME}")"

CFG_PATH="${INSTALL_DIR}/config/agent.toml"
if [[ -z "${NODE_ID}" ]]; then
  NODE_ID="$(toml_get_str "${CFG_PATH}" "node_id")"
fi
if [[ -z "${CONTROL_URL}" ]]; then
  CONTROL_URL="$(toml_get_str "${CFG_PATH}" "control_url")"
fi
CONTROL_URL="${CONTROL_URL%/}"

if [[ -z "${DATA_DIR}" && -f "${CFG_PATH}" ]]; then
  UPD_DIR="$(toml_get_str "${CFG_PATH}" "update_state_dir")"
  if [[ -n "${UPD_DIR}" && "${UPD_DIR}" == /* ]]; then
    DATA_DIR="$(dirname "$(dirname "${UPD_DIR}")")"
  fi
  if [[ -z "${DATA_DIR}" ]]; then
    WS_ROOT="$(toml_get_str "${CFG_PATH}" "workspace_root")"
    if [[ -n "${WS_ROOT}" && "${WS_ROOT}" == /* ]]; then
      DATA_DIR="$(dirname "$(dirname "${WS_ROOT}")")"
    fi
  fi
fi
if [[ -z "${DATA_DIR}" ]]; then
  DATA_DIR="${USER_HOME}/.taskflow/agent"
fi
DATA_DIR="$(abspath "${DATA_DIR}" "${USER_HOME}")"

if [[ -f "${UNIT_PATH}" ]]; then
  if [[ "${EUID}" -ne 0 ]]; then
    echo "ERROR: Removing ${UNIT_PATH} requires root privileges (re-run with sudo)." >&2
    exit 1
  fi
  systemctl disable --now taskflow-agent.service >/dev/null 2>&1 || true
  rm -f "${UNIT_PATH}"
  systemctl daemon-reload >/dev/null 2>&1 || true
  echo "[uninstall] Removed systemd unit taskflow-agent.service."
fi

TARGET_BIN="${INSTALL_DIR}/bin/taskflow-agent"
stop_pid_file "${DATA_DIR}/agent.pid"
stop_exe_processes "${TARGET_BIN}"

if [[ "${DEREGISTER}" -eq 1 ]]; then
  if [[ -n "${CONTROL_URL}" && -n "${NODE_ID}" ]]; then
    if command -v curl >/dev/null 2>&1; then
      http_code="$(curl --noproxy '*' -s -o /dev/null -w '%{http_code}' --max-time 5 -X DELETE "${CONTROL_URL}/api/v1/nodes/${NODE_ID}" || echo "000")"
      case "${http_code}" in
        200|204) echo "[uninstall] Deregistered node '${NODE_ID}' from Control (${CONTROL_URL})." ;;
        404)     echo "[uninstall] Node '${NODE_ID}' is already absent on Control (${CONTROL_URL})." ;;
        *)       echo "[uninstall] WARNING: Could not deregister '${NODE_ID}' on ${CONTROL_URL} (HTTP ${http_code})." >&2 ;;
      esac
    else
      echo "[uninstall] WARNING: curl not found; skipping Control deregistration." >&2
    fi
  else
    echo "[uninstall] WARNING: --deregister skipped (missing control_url or node_id)." >&2
  fi
fi

rm -f "${TARGET_BIN}" "${INSTALL_DIR}/taskflow-agent" "${INSTALL_DIR}/start-agent.sh"
rmdir "${INSTALL_DIR}/bin" 2>/dev/null || true

if [[ "${PURGE_CONFIG}" -eq 1 ]]; then
  rm -f "${CFG_PATH}"
  rmdir "${INSTALL_DIR}/config" 2>/dev/null || true
  if [[ "${PURGE_ALL}" -eq 1 ]]; then
    if safe_purge_path "${INSTALL_DIR}" "${USER_HOME}"; then
      rm -rf "${INSTALL_DIR}"
    else
      echo "[uninstall] Refusing unsafe --purge removal of install dir '${INSTALL_DIR}'." >&2
    fi
  else
    rmdir "${INSTALL_DIR}" 2>/dev/null || true
  fi
fi

echo "[uninstall] Uninstalled taskflow-agent from ${INSTALL_DIR}."
if [[ "${PURGE_ALL}" -eq 1 ]]; then
  if safe_purge_path "${DATA_DIR}" "${USER_HOME}"; then
    rm -rf "${DATA_DIR}"
    echo "[uninstall] Purged data directory: ${DATA_DIR}"
  else
    echo "ERROR: Refusing unsafe --purge removal of data dir '${DATA_DIR}'." >&2
    exit 1
  fi
else
  echo "[uninstall] Preserved data directory: ${DATA_DIR} (pass --purge to delete data as well)"
fi
