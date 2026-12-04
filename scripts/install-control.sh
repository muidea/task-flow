#!/usr/bin/env bash
set -euo pipefail

INSTALL_DIR=""
DATA_DIR=""
TARGET_USER=""
LISTEN_PORT="8080"
CONTROL_ADVERTISE_URL=""
BINARY_PATH=""
VERSION=""
ALLOW_PRERELEASE=0
GITHUB_REPO="muidea/task-flow"
PROXY_URL=""
ENABLE_SYSTEMD=0
START_NOW=0
UNINSTALL=0

usage() {
  cat <<'EOF'
Usage: install-control.sh [OPTIONS]

Options:
  --install-dir <DIR>            Install dir (default: /opt/taskflow-control for root/systemd,
                                 or ~/.local/taskflow-control for regular user)
  --data-dir <DIR>               Persistent data dir (default: <USER_HOME>/.taskflow/control)
  --user <USER>                  Service owner user (default: SUDO_USER or current user)
  --listen-port <PORT>           Control HTTP listen port (default: 8080)
  --control-advertise-url <URL>  Public/LAN Control URL advertised to remote agents (optional)
  --binary <PATH>                Local taskflow-control binary (auto-detected if nearby)
  --version <VER>                Release tag/version to download from GitHub Releases
  --prerelease                   Allow downloading prerelease versions from GitHub Releases
  --github-repo <OWNER/REPO>     GitHub repository for releases (default: muidea/task-flow)
  --proxy <URL>                  HTTP/HTTPS proxy for GitHub API & binary download only
  --systemd                      Install & enable systemd service taskflow-control.service
  --start                        Start daemon in background if --systemd is not used
  --uninstall                    Stop and remove service/binaries (preserves data directory)
  -h, --help                     Show this help
EOF
}

require_arg() {
  if [[ "$2" -lt 2 ]]; then
    echo "ERROR: option '$1' requires a value." >&2
    usage
    exit 1
  fi
}

escape_toml() {
  printf '%s' "$1" | sed 's/\\/\\\\/g; s/"/\\"/g'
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
      /*) printf '%s\n' "$p" ;;
      *) printf '%s/%s\n' "$(pwd)" "$p" ;;
    esac
  fi
}

curl_github() {
  local args=(-fsSL -H "Accept: application/vnd.github+json" -H "User-Agent: taskflow-installer")
  if [[ -n "${PROXY_URL}" ]]; then
    args+=(--proxy "${PROXY_URL}")
  fi
  curl "${args[@]}" "$@"
}

curl_github_status() {
  local url="$1"
  local out_file="$2"
  local args=(-sSL -o "${out_file}" -w '%{http_code}' -H "Accept: application/vnd.github+json" -H "User-Agent: taskflow-installer")
  if [[ -n "${PROXY_URL}" ]]; then
    args+=(--proxy "${PROXY_URL}")
  fi
  curl "${args[@]}" "${url}" || echo "000"
}

json_extract_manifest_url() {
  local json_file="$1"
  if command -v python3 >/dev/null 2>&1; then
    python3 - "${json_file}" <<'PYEOF'
import json, sys
data = json.load(open(sys.argv[1], encoding="utf-8"))
def find_manifest(rel):
    if rel.get("draft"):
        return ""
    for a in rel.get("assets") or []:
        if a.get("name") == "release-manifest.json":
            return a.get("browser_download_url") or ""
    return ""
if isinstance(data, list):
    for rel in data:
        u = find_manifest(rel)
        if u:
            print(u)
            break
elif isinstance(data, dict):
    u = find_manifest(data)
    if u:
        print(u)
PYEOF
  elif command -v jq >/dev/null 2>&1; then
    jq -r 'if type=="array" then [.[] | select(.draft != true) | (.assets[]? | select(.name=="release-manifest.json") | .browser_download_url)][0] // "" else (select(.draft != true) | .assets[]? | select(.name=="release-manifest.json") | .browser_download_url) // "" end' "${json_file}"
  else
    echo "ERROR: python3 or jq is required to parse GitHub release metadata." >&2
    return 1
  fi
}

json_extract_artifact() {
  local manifest_file="$1"
  local platform="$2"
  local role="$3"
  if command -v python3 >/dev/null 2>&1; then
    python3 - "${manifest_file}" "${platform}" "${role}" <<'PYEOF'
import json, sys
m = json.load(open(sys.argv[1], encoding="utf-8"))
entry = ((m.get("artifacts") or {}).get(sys.argv[2]) or {}).get(sys.argv[3]) or {}
ver = m.get("version") or ""
url = entry.get("url") or ""
sha = (entry.get("sha256") or "").strip().lower()
if not url or not sha:
    sys.exit(1)
print(f"{ver}\t{url}\t{sha}")
PYEOF
  elif command -v jq >/dev/null 2>&1; then
    jq -r --arg p "${platform}" --arg r "${role}" '
      .artifacts[$p][$r] as $e |
      if ($e.url // "") == "" or ($e.sha256 // "") == "" then error("missing") else
      "\(.version // "")\t\($e.url)\t\($e.sha256 | ascii_downcase)"
      end
    ' "${manifest_file}"
  else
    return 1
  fi
}

verify_sha256() {
  local file="$1"
  local expected
  expected="$(printf '%s' "$2" | tr '[:upper:]' '[:lower:]')"
  local actual
  if command -v sha256sum >/dev/null 2>&1; then
    actual="$(sha256sum "${file}" | awk '{print tolower($1)}')"
  elif command -v shasum >/dev/null 2>&1; then
    actual="$(shasum -a 256 "${file}" | awk '{print tolower($1)}')"
  else
    echo "ERROR: sha256sum or shasum is required to verify binary integrity." >&2
    return 1
  fi
  if [[ "${actual}" != "${expected}" ]]; then
    echo "ERROR: SHA256 mismatch for downloaded binary (expected ${expected}, got ${actual})." >&2
    return 1
  fi
}

stop_pid_file() {
  local pid_file="$1"
  if [[ ! -f "${pid_file}" ]]; then
    return 0
  fi
  local pid
  pid="$(cat "${pid_file}" 2>/dev/null || true)"
  if [[ -n "${pid}" ]] && kill -0 "${pid}" 2>/dev/null; then
    echo "[install] Stopping running taskflow-control (PID ${pid})..."
    kill -TERM "${pid}" 2>/dev/null || true
    for _ in $(seq 1 30); do
      if ! kill -0 "${pid}" 2>/dev/null; then
        break
      fi
      sleep 0.5
    done
    if kill -0 "${pid}" 2>/dev/null; then
      kill -KILL "${pid}" 2>/dev/null || true
    fi
  fi
  rm -f "${pid_file}"
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --install-dir) require_arg "$1" "$#"; INSTALL_DIR="$2"; shift 2 ;;
    --data-dir) require_arg "$1" "$#"; DATA_DIR="$2"; shift 2 ;;
    --user) require_arg "$1" "$#"; TARGET_USER="$2"; shift 2 ;;
    --listen-port) require_arg "$1" "$#"; LISTEN_PORT="$2"; shift 2 ;;
    --control-advertise-url) require_arg "$1" "$#"; CONTROL_ADVERTISE_URL="$2"; shift 2 ;;
    --binary) require_arg "$1" "$#"; BINARY_PATH="$2"; shift 2 ;;
    --version) require_arg "$1" "$#"; VERSION="$2"; shift 2 ;;
    --prerelease) ALLOW_PRERELEASE=1; shift ;;
    --github-repo) require_arg "$1" "$#"; GITHUB_REPO="$2"; shift 2 ;;
    --proxy) require_arg "$1" "$#"; PROXY_URL="$2"; shift 2 ;;
    --systemd) ENABLE_SYSTEMD=1; shift ;;
    --start) START_NOW=1; shift ;;
    --uninstall) UNINSTALL=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option: $1" >&2; usage; exit 1 ;;
  esac
done

if [[ "${ENABLE_SYSTEMD}" -eq 1 && "${EUID}" -ne 0 ]]; then
  echo "ERROR: --systemd requires root privileges (re-run with sudo)." >&2
  exit 1
fi

RUN_USER="${TARGET_USER:-${SUDO_USER:-$(id -un)}}"
RUN_GROUP="$(id -gn "${RUN_USER}" 2>/dev/null || id -gn)"
USER_HOME="$(getent passwd "${RUN_USER}" 2>/dev/null | cut -d: -f6 || true)"
if [[ -z "${USER_HOME}" ]]; then
  if [[ "${RUN_USER}" == "root" ]]; then
    USER_HOME="/root"
  else
    USER_HOME="${HOME:-/tmp}"
  fi
fi

if [[ -z "${INSTALL_DIR}" ]]; then
  if [[ "${EUID}" -eq 0 || "${ENABLE_SYSTEMD}" -eq 1 ]]; then
    INSTALL_DIR="/opt/taskflow-control"
  else
    INSTALL_DIR="${USER_HOME}/.local/taskflow-control"
  fi
fi
if [[ -z "${DATA_DIR}" ]]; then
  DATA_DIR="${USER_HOME}/.taskflow/control"
fi

INSTALL_DIR="$(abspath "${INSTALL_DIR}" "${USER_HOME}")"
DATA_DIR="$(abspath "${DATA_DIR}" "${USER_HOME}")"

if [[ "${UNINSTALL}" -eq 1 ]]; then
  UNIT_PATH="/etc/systemd/system/taskflow-control.service"
  if [[ -f "${UNIT_PATH}" ]]; then
    if [[ "${EUID}" -ne 0 ]]; then
      echo "ERROR: Removing ${UNIT_PATH} requires root (re-run with sudo)." >&2
      exit 1
    fi
    systemctl disable --now taskflow-control.service >/dev/null 2>&1 || true
    rm -f "${UNIT_PATH}"
    systemctl daemon-reload >/dev/null 2>&1 || true
    echo "[uninstall] Removed systemd unit taskflow-control.service."
  fi
  stop_pid_file "${DATA_DIR}/control.pid"
  rm -f "${INSTALL_DIR}/bin/taskflow-control" "${INSTALL_DIR}/start-control.sh"
  rmdir "${INSTALL_DIR}/bin" 2>/dev/null || true
  echo "[uninstall] Uninstalled taskflow-control from ${INSTALL_DIR}."
  echo "[uninstall] Preserved data directory: ${DATA_DIR}"
  exit 0
fi

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT

SCRIPT_PATH="${BASH_SOURCE[0]:-}"
if [[ -z "${BINARY_PATH}" && -z "${VERSION}" && -n "${SCRIPT_PATH}" && -f "${SCRIPT_PATH}" ]]; then
  SCRIPT_DIR="$(cd "$(dirname "${SCRIPT_PATH}")" && pwd)"
  for cand in \
    "${SCRIPT_DIR}/taskflow-control" \
    "${SCRIPT_DIR}/../bin/taskflow-control" \
    "${SCRIPT_DIR}/../target/release/taskflow-control" \
    "./taskflow-control" \
    "./bin/taskflow-control"; do
    if [[ -f "${cand}" ]]; then
      BINARY_PATH="${cand}"
      break
    fi
  done
fi

if [[ -z "${BINARY_PATH}" ]]; then
  REL_JSON="${TMP_DIR}/release.json"
  MANIFEST_JSON="${TMP_DIR}/release-manifest.json"
  MANIFEST_URL=""

  if [[ -n "${VERSION}" ]]; then
    CLEAN_VER="${VERSION#v}"
    CLEAN_VER="${CLEAN_VER#V}"
    for tag in "v${CLEAN_VER}" "${CLEAN_VER}" "${VERSION}"; do
      code="$(curl_github_status "https://api.github.com/repos/${GITHUB_REPO}/releases/tags/${tag}" "${REL_JSON}")"
      if [[ "${code}" == "200" ]]; then
        MANIFEST_URL="$(json_extract_manifest_url "${REL_JSON}" || true)"
        if [[ -n "${MANIFEST_URL}" ]]; then
          break
        fi
      fi
    done
    if [[ -z "${MANIFEST_URL}" ]]; then
      echo "ERROR: Release '${VERSION}' with release-manifest.json not found in ${GITHUB_REPO}." >&2
      exit 1
    fi
  else
    if [[ "${ALLOW_PRERELEASE}" -eq 0 ]]; then
      code="$(curl_github_status "https://api.github.com/repos/${GITHUB_REPO}/releases/latest" "${REL_JSON}")"
      if [[ "${code}" == "200" ]]; then
        MANIFEST_URL="$(json_extract_manifest_url "${REL_JSON}" || true)"
      fi
      if [[ -z "${MANIFEST_URL}" ]]; then
        echo "[install] No stable release found; checking latest non-draft prerelease..."
      fi
    fi
    if [[ -z "${MANIFEST_URL}" ]]; then
      code="$(curl_github_status "https://api.github.com/repos/${GITHUB_REPO}/releases?per_page=15" "${REL_JSON}")"
      if [[ "${code}" != "200" ]]; then
        echo "ERROR: Failed to query GitHub Releases for ${GITHUB_REPO} (HTTP ${code})." >&2
        exit 1
      fi
      MANIFEST_URL="$(json_extract_manifest_url "${REL_JSON}" || true)"
    fi
    if [[ -z "${MANIFEST_URL}" ]]; then
      echo "ERROR: No release with release-manifest.json found in ${GITHUB_REPO}." >&2
      exit 1
    fi
  fi

  echo "[install] Downloading release manifest: ${MANIFEST_URL}"
  curl_github "${MANIFEST_URL}" -o "${MANIFEST_JSON}"

  ARTIFACT_LINE="$(json_extract_artifact "${MANIFEST_JSON}" "linux-x86_64" "control" || true)"
  if [[ -z "${ARTIFACT_LINE}" ]]; then
    echo "ERROR: Missing linux-x86_64 control artifact in release-manifest.json." >&2
    exit 1
  fi
  IFS=$'\t' read -r DL_VER DL_URL DL_SHA256 <<< "${ARTIFACT_LINE}"
  echo "[install] Downloading taskflow-control v${DL_VER} from GitHub Releases..."
  DL_BIN="${TMP_DIR}/taskflow-control"
  curl_github "${DL_URL}" -o "${DL_BIN}"
  verify_sha256 "${DL_BIN}" "${DL_SHA256}"
  echo "[install] Verified SHA256: ${DL_SHA256}"
  BINARY_PATH="${DL_BIN}"
elif [[ ! -f "${BINARY_PATH}" ]]; then
  echo "ERROR: Specified --binary does not exist: ${BINARY_PATH}" >&2
  exit 1
else
  echo "[install] Using local binary: ${BINARY_PATH}"
fi

if [[ "${EUID}" -eq 0 ]] && command -v systemctl >/dev/null 2>&1 && systemctl is-active --quiet taskflow-control.service 2>/dev/null; then
  systemctl stop taskflow-control.service >/dev/null 2>&1 || true
fi
stop_pid_file "${DATA_DIR}/control.pid"

mkdir -p \
  "${INSTALL_DIR}/bin" \
  "${INSTALL_DIR}/config" \
  "${DATA_DIR}/logs" \
  "${DATA_DIR}/updates/cache" \
  "${DATA_DIR}/updates/backup" \
  "${DATA_DIR}/updates/state"

TARGET_BIN="${INSTALL_DIR}/bin/taskflow-control"
if [[ ! -e "${TARGET_BIN}" || ! "${BINARY_PATH}" -ef "${TARGET_BIN}" ]]; then
  cp "${BINARY_PATH}" "${TARGET_BIN}.tmp"
  chmod +x "${TARGET_BIN}.tmp"
  mv -f "${TARGET_BIN}.tmp" "${TARGET_BIN}"
else
  chmod +x "${TARGET_BIN}"
fi

DB_TOML="$(escape_toml "sqlite://${DATA_DIR}/taskflow.db")"
REPO_TOML="$(escape_toml "${GITHUB_REPO}")"
CACHE_TOML="$(escape_toml "${DATA_DIR}/updates/cache")"
BACKUP_TOML="$(escape_toml "${DATA_DIR}/updates/backup")"
STATE_TOML="$(escape_toml "${DATA_DIR}/updates/state")"

EXTRA_UPDATE_LINES=""
if [[ -n "${CONTROL_ADVERTISE_URL}" ]]; then
  ADV_TOML="$(escape_toml "${CONTROL_ADVERTISE_URL%/}")"
  EXTRA_UPDATE_LINES+=$'\n'"control_advertise_url = \"${ADV_TOML}\""
fi
if [[ -n "${PROXY_URL}" ]]; then
  PROXY_TOML="$(escape_toml "${PROXY_URL}")"
  EXTRA_UPDATE_LINES+=$'\n'"update_http_proxy = \"${PROXY_TOML}\""
fi

cat > "${INSTALL_DIR}/config/control.toml" <<EOF
[application]
name = "taskflow-control"

[initiators.storage]
enabled = true

[initiators.storage.config]
database_url = "${DB_TOML}"
max_connections = 8

[modules.node-registry]
enabled = true

[modules.node-registry.config]
suspect_after_secs = 20
unreachable_after_secs = 60

[modules.state-ledger]
enabled = true

[modules.migration-orchestrator]
enabled = true

[modules.auto-scheduler]
enabled = true

[modules.auto-scheduler.config]
scan_interval_secs = 5
auto_rebalance_on_unreachable = true

[modules.control-http]
enabled = true

[modules.control-http.config]
listen_addr = "0.0.0.0:${LISTEN_PORT}"
enable_ui = true

[modules.control-http.config.update]
enabled = true
github_repo = "${REPO_TOML}"
cache_dir = "${CACHE_TOML}"
backup_dir = "${BACKUP_TOML}"
state_dir = "${STATE_TOML}"${EXTRA_UPDATE_LINES}

[messaging]
default_queue_capacity = 256
per_shard_capacity = 64
publish_when_full = "reject"

[shutdown]
grace_period_secs = 30
EOF

cat > "${INSTALL_DIR}/start-control.sh" <<EOF
#!/usr/bin/env bash
set -euo pipefail
cd "${INSTALL_DIR}"
exec "${TARGET_BIN}" --config "${INSTALL_DIR}/config/control.toml"
EOF
chmod +x "${INSTALL_DIR}/start-control.sh"

if [[ "${EUID}" -eq 0 && "${RUN_USER}" != "root" ]]; then
  chown -R "${RUN_USER}:${RUN_GROUP}" "${INSTALL_DIR}" "${DATA_DIR}"
fi

echo "[install] Configured taskflow-control:"
echo "  Binary     : ${TARGET_BIN}"
echo "  Config     : ${INSTALL_DIR}/config/control.toml"
echo "  Data dir   : ${DATA_DIR}"
echo "  Service OS : owner=${RUN_USER}:${RUN_GROUP}, listen=0.0.0.0:${LISTEN_PORT}"

if [[ "${ENABLE_SYSTEMD}" -eq 1 ]]; then
  UNIT_PATH="/etc/systemd/system/taskflow-control.service"
  cat > "${UNIT_PATH}" <<EOF
[Unit]
Description=TaskFlow Control Plane
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=${RUN_USER}
Group=${RUN_GROUP}
Environment=HOME=${USER_HOME}
Environment=RUST_LOG=info,taskflow_control=info,modorch=info
WorkingDirectory=${INSTALL_DIR}
ExecStart="${TARGET_BIN}" --config "${INSTALL_DIR}/config/control.toml" --hosting-mode systemd
Restart=always
RestartSec=3
KillSignal=SIGTERM
TimeoutStopSec=40

[Install]
WantedBy=multi-user.target
EOF
  systemctl daemon-reload
  systemctl enable taskflow-control.service
  systemctl restart taskflow-control.service
  echo "[install] Systemd service taskflow-control.service enabled and started."
elif [[ "${START_NOW}" -eq 1 ]]; then
  if [[ "${EUID}" -eq 0 && "${RUN_USER}" != "root" ]]; then
    if command -v runuser >/dev/null 2>&1; then
      runuser -u "${RUN_USER}" -- env HOME="${USER_HOME}" bash -c \
        'nohup "$1" --config "$2" >"$3" 2>&1 & echo $! > "$4"' _ \
        "${TARGET_BIN}" "${INSTALL_DIR}/config/control.toml" "${DATA_DIR}/logs/control.log" "${DATA_DIR}/control.pid"
    else
      su -s /bin/bash "${RUN_USER}" -c \
        'HOME="$1" nohup "$2" --config "$3" >"$4" 2>&1 & echo $! > "$5"' _ \
        "${USER_HOME}" "${TARGET_BIN}" "${INSTALL_DIR}/config/control.toml" "${DATA_DIR}/logs/control.log" "${DATA_DIR}/control.pid"
    fi
    CTRL_PID="$(cat "${DATA_DIR}/control.pid")"
  else
    nohup "${TARGET_BIN}" --config "${INSTALL_DIR}/config/control.toml" \
      >"${DATA_DIR}/logs/control.log" 2>&1 &
    CTRL_PID=$!
    echo "${CTRL_PID}" > "${DATA_DIR}/control.pid"
  fi
  echo "[install] Started background control (PID ${CTRL_PID}, owner=${RUN_USER})."
fi

if [[ "${ENABLE_SYSTEMD}" -eq 1 || "${START_NOW}" -eq 1 ]]; then
  healthy=0
  for _ in $(seq 1 30); do
    if curl --noproxy '*' -sf "http://127.0.0.1:${LISTEN_PORT}/healthz" >/dev/null 2>&1; then
      healthy=1
      break
    fi
    sleep 0.5
  done
  if [[ "${healthy}" -eq 1 ]]; then
    echo "[install] Control confirmed healthy at http://127.0.0.1:${LISTEN_PORT}/healthz"
    echo "[install] Web Console: http://127.0.0.1:${LISTEN_PORT}/"
  else
    echo "[install] WARNING: Control did not answer /healthz yet; check logs (${DATA_DIR}/logs/control.log or journalctl -u taskflow-control)."
  fi
else
  echo "[install] Run '${INSTALL_DIR}/start-control.sh' to start taskflow-control."
fi
