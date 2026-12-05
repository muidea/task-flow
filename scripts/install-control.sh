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

normalize_http_proxy() {
  local raw="${1:-}"
  raw="$(printf '%s' "${raw}" | tr -d '\r' | sed -E 's/^[[:space:]]+|[[:space:]]+$//g; s/^["'\'']|["'\'']$//g')"
  [[ -n "${raw}" ]] || return 1
  case "${raw}" in
    http://*|https://*|HTTP://*|HTTPS://*)
      printf '%s' "${raw%/}"
      return 0
      ;;
    *://*)
      # Skip non-HTTP(S) schemes such as socks5:// unless explicit.
      return 1
      ;;
    *)
      printf 'http://%s' "${raw%/}"
      return 0
      ;;
  esac
}

tcp_port_reachable() {
  local host="$1"
  local port="$2"
  if command -v python3 >/dev/null 2>&1; then
    python3 - "${host}" "${port}" <<'PYEOF'
import socket, sys
s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
s.settimeout(0.25)
try:
    sys.exit(0 if s.connect_ex((sys.argv[1], int(sys.argv[2]))) == 0 else 1)
except OSError:
    sys.exit(1)
finally:
    s.close()
PYEOF
    return $?
  fi
  return 1
}

trim_ws() {
  printf '%s' "${1:-}" | tr -d '\r' | sed -E 's/^[[:space:]]+|[[:space:]]+$//g'
}

proxy_loopback_usable() {
  local norm="$1"
  local hp host port
  hp="${norm#*://}"
  hp="${hp##*@}"
  hp="${hp%%/*}"
  if [[ "${hp}" == \[*\]* ]]; then
    host="${hp#\[}"
    host="${host%%\]*}"
    port="${hp#*\]:}"
    [[ "${port}" != "${hp}" && -n "${port}" ]] || port="8080"
  else
    host="${hp%%:*}"
    port="${hp##*:}"
    [[ "${port}" != "${hp}" && -n "${port}" ]] || port="8080"
  fi
  if [[ "${host}" == "127.0.0.1" || "${host}" == "localhost" || "${host}" == "::1" ]]; then
    tcp_port_reachable "127.0.0.1" "${port}" || tcp_port_reachable "::1" "${port}"
    return $?
  fi
  return 0
}

parse_win_proxy_server() {
  local raw
  raw="$(trim_ws "${1:-}")"
  [[ -n "${raw}" ]] || return 1
  if [[ "${raw}" != *=* ]]; then
    normalize_http_proxy "${raw}"
    return $?
  fi
  local candidate=""
  candidate="$(printf '%s' "${raw}" | tr ';,' '\n' | awk -F= 'tolower($1)=="https"{print $2; exit}')"
  if [[ -z "${candidate}" ]]; then
    candidate="$(printf '%s' "${raw}" | tr ';,' '\n' | awk -F= 'tolower($1)=="http"{print $2; exit}')"
  fi
  [[ -n "${candidate}" ]] && normalize_http_proxy "${candidate}"
}

detect_system_proxy() {
  local target_url="${1:-https://api.github.com/}"
  local k v norm
  for k in HTTPS_PROXY https_proxy HTTP_PROXY http_proxy ALL_PROXY all_proxy; do
    v="${!k:-}"
    if norm="$(normalize_http_proxy "${v}" 2>/dev/null)"; then
      printf '%s' "${norm}"
      return 0
    fi
  done

  if [[ -r /etc/environment ]]; then
    for k in HTTPS_PROXY https_proxy HTTP_PROXY http_proxy ALL_PROXY all_proxy; do
      v="$(grep -E "^[[:space:]]*(export[[:space:]]+)?${k}=" /etc/environment 2>/dev/null | head -n1 | cut -d= -f2- || true)"
      if norm="$(normalize_http_proxy "${v}" 2>/dev/null)"; then
        printf '%s' "${norm}"
        return 0
      fi
    done
  fi

  local kio_file="${USER_HOME:-${HOME:-}}/.config/kioslaverc"
  if [[ -r "${kio_file}" ]]; then
    local ptype
    ptype="$(trim_ws "$(grep -E '^[[:space:]]*ProxyType=' "${kio_file}" 2>/dev/null | head -n1 | cut -d= -f2- || true)")"
    if [[ "${ptype}" == "1" ]]; then
      for k in httpsProxy httpProxy; do
        v="$(grep -E "^[[:space:]]*${k}=" "${kio_file}" 2>/dev/null | head -n1 | cut -d= -f2- || true)"
        if norm="$(normalize_http_proxy "${v}" 2>/dev/null)" && proxy_loopback_usable "${norm}"; then
          printf '%s' "${norm}"
          return 0
        fi
      done
    fi
  fi

  if command -v gsettings >/dev/null 2>&1; then
    local gmode="" ghost="" gport=""
    if [[ "${EUID}" -eq 0 && -n "${RUN_USER:-}" && "${RUN_USER}" != "root" ]] && command -v runuser >/dev/null 2>&1; then
      gmode="$(runuser -u "${RUN_USER}" -- gsettings get org.gnome.system.proxy mode 2>/dev/null | tr -d "'" || true)"
      if [[ "${gmode}" == "manual" ]]; then
        ghost="$(runuser -u "${RUN_USER}" -- gsettings get org.gnome.system.proxy.https host 2>/dev/null | tr -d "'" || true)"
        gport="$(runuser -u "${RUN_USER}" -- gsettings get org.gnome.system.proxy.https port 2>/dev/null || true)"
        if [[ -z "${ghost}" || "${gport}" == "0" || -z "${gport}" ]]; then
          ghost="$(runuser -u "${RUN_USER}" -- gsettings get org.gnome.system.proxy.http host 2>/dev/null | tr -d "'" || true)"
          gport="$(runuser -u "${RUN_USER}" -- gsettings get org.gnome.system.proxy.http port 2>/dev/null || true)"
        fi
      fi
    else
      gmode="$(gsettings get org.gnome.system.proxy mode 2>/dev/null | tr -d "'" || true)"
      if [[ "${gmode}" == "manual" ]]; then
        ghost="$(gsettings get org.gnome.system.proxy.https host 2>/dev/null | tr -d "'" || true)"
        gport="$(gsettings get org.gnome.system.proxy.https port 2>/dev/null || true)"
        if [[ -z "${ghost}" || "${gport}" == "0" || -z "${gport}" ]]; then
          ghost="$(gsettings get org.gnome.system.proxy.http host 2>/dev/null | tr -d "'" || true)"
          gport="$(gsettings get org.gnome.system.proxy.http port 2>/dev/null || true)"
        fi
      fi
    fi
    if [[ -n "${ghost}" && -n "${gport}" && "${gport}" != "0" ]]; then
      local gnorm="http://${ghost}:${gport}"
      if proxy_loopback_usable "${gnorm}"; then
        printf '%s' "${gnorm}"
        return 0
      fi
    fi
  fi

  if [[ -x /mnt/c/Windows/System32/reg.exe ]] && grep -qiE 'microsoft|wsl' /proc/sys/kernel/osrelease /proc/version 2>/dev/null; then
    local reg_out penable pserver pac_url ps_raw wsl_norm=""
    reg_out="$(/mnt/c/Windows/System32/reg.exe query 'HKCU\Software\Microsoft\Windows\CurrentVersion\Internet Settings' 2>/dev/null | tr -d '\r' || true)"
    penable="$(printf '%s\n' "${reg_out}" | awk '$1=="ProxyEnable"{print tolower($3); exit}' || true)"
    if [[ "${penable}" == "0x1" || "${penable}" == "1" ]]; then
      pserver="$(printf '%s\n' "${reg_out}" | awk '$1=="ProxyServer"{ $1=""; $2=""; sub(/^[[:space:]]+/, ""); print; exit }' || true)"
      wsl_norm="$(parse_win_proxy_server "${pserver}" 2>/dev/null || true)"
    fi
    if [[ -z "${wsl_norm}" ]]; then
      pac_url="$(printf '%s\n' "${reg_out}" | awk '$1=="AutoConfigURL"{ $1=""; $2=""; sub(/^[[:space:]]+/, ""); print; exit }' || true)"
      if [[ -n "${pac_url}" && -x /mnt/c/Windows/System32/WindowsPowerShell/v1.0/powershell.exe ]]; then
        ps_raw="$(WSLENV="${WSLENV:+${WSLENV}:}TF_TARGET_URL" TF_TARGET_URL="${target_url}" /mnt/c/Windows/System32/WindowsPowerShell/v1.0/powershell.exe -NoProfile -NonInteractive -Command 'try { $u=[Uri]$env:TF_TARGET_URL; $p=[System.Net.WebRequest]::GetSystemWebProxy(); if ($p -and -not $p.IsBypassed($u)) { $pu=$p.GetProxy($u); if ($pu -and $pu.AbsoluteUri -ne $u.AbsoluteUri) { Write-Output $pu.AbsoluteUri } } } catch {}' 2>/dev/null | tr -d '\r' | head -n1 || true)"
        wsl_norm="$(normalize_http_proxy "${ps_raw}" 2>/dev/null || true)"
      fi
    fi
    if [[ -n "${wsl_norm}" ]]; then
      local hp host port gw
      hp="${wsl_norm#*://}"
      hp="${hp##*@}"
      hp="${hp%%/*}"
      if [[ "${hp}" == \[*\]* ]]; then
        host="${hp#\[}"
        host="${host%%\]*}"
        port="${hp#*\]:}"
        [[ "${port}" != "${hp}" && -n "${port}" ]] || port="8080"
      else
        host="${hp%%:*}"
        port="${hp##*:}"
        if [[ "${port}" == "${hp}" || -z "${port}" ]]; then port="8080"; fi
      fi
      if [[ "${host}" == "127.0.0.1" || "${host}" == "localhost" || "${host}" == "::1" ]]; then
        if tcp_port_reachable "127.0.0.1" "${port}"; then
          printf 'http://127.0.0.1:%s' "${port}"
          return 0
        fi
        if tcp_port_reachable "::1" "${port}"; then
          printf 'http://[::1]:%s' "${port}"
          return 0
        fi
        gw="$(ip route show default 2>/dev/null | awk '{for(i=1;i<=NF;i++) if($i=="via"){print $(i+1); exit}}' || true)"
        if [[ -n "${gw}" ]] && tcp_port_reachable "${gw}" "${port}"; then
          printf 'http://%s:%s' "${gw}" "${port}"
          return 0
        fi
      else
        printf '%s' "${wsl_norm}"
        return 0
      fi
    fi
  fi

  return 0
}

curl_github() {
  local args=(-fsSL -H "Accept: application/vnd.github+json" -H "User-Agent: taskflow-installer")
  local eff="${EFFECTIVE_PROXY:-${PROXY_URL:-}}"
  if [[ -n "${eff}" ]]; then
    args+=(--proxy "${eff}")
  fi
  curl "${args[@]}" "$@"
}

curl_github_status() {
  local url="$1"
  local out_file="$2"
  local args=(-sSL -o "${out_file}" -w '%{http_code}' -H "Accept: application/vnd.github+json" -H "User-Agent: taskflow-installer")
  local eff="${EFFECTIVE_PROXY:-${PROXY_URL:-}}"
  if [[ -n "${eff}" ]]; then
    args+=(--proxy "${eff}")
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
    if not isinstance(rel, dict) or rel.get("draft"):
        return ""
    for a in rel.get("assets") or []:
        if a.get("name") == "release-manifest.json":
            u = (a.get("browser_download_url") or "").strip()
            if u:
                return u
    return ""
def semver_key(rel):
    tag = str(rel.get("tag_name") or "")
    s = tag.strip().lstrip("vV").split("+", 1)[0]
    core, sep, pre = s.partition("-")
    parts = core.split(".")
    valid = (1 <= len(parts) <= 3) and all(p.isascii() and p.isdigit() for p in parts)
    pub = str(rel.get("published_at") or "")
    if not valid:
        return (0, (0, 0, 0), 0, (), pub, tag)
    nums = [int(p) for p in parts] + [0] * (3 - len(parts))
    if not sep:
        return (1, tuple(nums), 1, (), pub, tag)
    pre_key = tuple(
        (0, int(seg), "") if (seg.isascii() and seg.isdigit()) else (1, 0, seg)
        for seg in pre.split(".")
    )
    return (1, tuple(nums), 0, pre_key, pub, tag)
if isinstance(data, list):
    best = None
    for rel in data:
        u = find_manifest(rel)
        if not u:
            continue
        k = semver_key(rel)
        if best is None or k > best[0]:
            best = (k, u)
    if best is not None:
        print(best[1])
elif isinstance(data, dict):
    u = find_manifest(data)
    if u:
        print(u)
PYEOF
  elif command -v jq >/dev/null 2>&1; then
    jq -r '
      def semver_key:
        (.tag_name // "") as $tag |
        ($tag | gsub("^\\s+|\\s+$"; "") | sub("^[vV]+"; "") | (split("+")[0] // "")) as $s |
        ($s | index("-")) as $di |
        (if $di == null then [$s, null] else [$s[:$di], $s[$di+1:]] end) as [$core, $pre] |
        ($core | split(".")) as $parts |
        (if ($parts | length) >= 1 and ($parts | length) <= 3 and ([$parts[] | test("^[0-9]+$")] | all) then
          (([$parts[] | tonumber] + [0, 0, 0])[:3]) as $nums |
          (if $pre == null then
            [1, $nums, 1, [], (.published_at // ""), $tag]
          else
            [1, $nums, 0, [($pre | split("."))[] | if test("^[0-9]+$") then [0, tonumber, ""] else [1, 0, .] end], (.published_at // ""), $tag]
          end)
        else
          [0, [0, 0, 0], 0, [], (.published_at // ""), $tag]
        end);
      def manifest_url:
        if .draft == true then "" else ([.assets[]? | select(.name == "release-manifest.json") | (.browser_download_url // "") | select(. != "")][0] // "") end;
      if type == "array" then
        ([.[] | manifest_url as $u | select($u != "") | {k: semver_key, u: $u}] | sort_by(.k) | last | .u) // ""
      elif type == "object" then
        manifest_url
      else
        ""
      end
    ' "${json_file}"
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
  EFFECTIVE_PROXY=""
  if [[ -n "${PROXY_URL}" ]]; then
    EFFECTIVE_PROXY="$(normalize_http_proxy "${PROXY_URL}" || printf '%s' "${PROXY_URL}")"
  else
    EFFECTIVE_PROXY="$(detect_system_proxy || true)"
    if [[ -n "${EFFECTIVE_PROXY}" ]]; then
      echo "[install] Auto-detected host system proxy for GitHub downloads: ${EFFECTIVE_PROXY}"
    fi
  fi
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
      code="$(curl_github_status "https://api.github.com/repos/${GITHUB_REPO}/releases?per_page=30" "${REL_JSON}")"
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
  "${DATA_DIR}/git-repos" \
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
GIT_REPOS_TOML="$(escape_toml "${DATA_DIR}/git-repos")"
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

[initiators.builtin-git]
enabled = true

[initiators.builtin-git.config]
repos_dir = "${GIT_REPOS_TOML}"
keep_recent_epochs = 2
default_token_ttl_secs = 3600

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

[modules.hosting-proxy]
enabled = true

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
