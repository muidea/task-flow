#!/usr/bin/env bash
set -euo pipefail

CONTROL_URL=""
INSTALL_DIR=""
DATA_DIR=""
TARGET_USER=""
BINARY_PATH=""
VERSION=""
ALLOW_PRERELEASE=0
GITHUB_REPO="muidea/task-flow"
FROM_CONTROL=0
PROXY_URL=""
NODE_ID=""
NODE_NAME=""
NODE_NAME_EXPLICIT=0
LISTEN_PORT="8081"
LISTEN_PORT_EXPLICIT=0
ADVERTISE_ENDPOINT=""
CONNECT_MODE=""
CONNECT_MODE_EXPLICIT=0
CLUSTER_TOKEN=""
CLUSTER_TOKEN_EXPLICIT=0
ZONE="default"
MAX_SLOTS=""
TAGS="Process,Git-Sync,linux"
TAGS_EXPLICIT=0
ENABLE_SYSTEMD=0
START_NOW=0
UNINSTALL=0
IS_WSL=0
WSL_DISTRO="${WSL_DISTRO_NAME:-}"

if [[ -n "${WSL_DISTRO}" ]] || grep -qiE 'microsoft|wsl' /proc/sys/kernel/osrelease /proc/version 2>/dev/null; then
  IS_WSL=1
  LISTEN_PORT="8082"
  TAGS="Process,Git-Sync,linux,wsl"
fi

usage() {
  cat <<'EOF'
Usage: install-agent.sh --control-url <URL> [OPTIONS]

Required (unless --uninstall):
  --control-url <URL>          TaskFlow Control URL (e.g. http://192.168.10.10:8080)

Options:
  --install-dir <DIR>          Install dir (default: /opt/taskflow-agent for root/systemd,
                               or ~/.local/taskflow-agent for regular user)
  --data-dir <DIR>             Persistent data dir (default: <USER_HOME>/.taskflow/agent)
  --user <USER>                Service owner user (default: SUDO_USER or current user)
  --binary <PATH>              Local taskflow-agent binary (auto-detected if nearby)
  --version <VER>              Release tag/version to download
  --prerelease                 Allow downloading prerelease versions from GitHub Releases
  --github-repo <OWNER/REPO>   GitHub repository for releases (default: muidea/task-flow)
  --from-control               Require downloading taskflow-agent binary directly from Control
  --proxy <URL>                HTTP/HTTPS proxy for GitHub API & binary download only
  --node-id <ID>               Worker node ID (default: sanitized hostname)
  --node-name <NAME>           Display name (default: hostname)
  --listen-port <PORT>         Agent RPC port (default: 8081, or 8082 on WSL)
  --advertise-endpoint <URL>   Reachable agent URL (default: tunnel://<node_id> in tunnel-only)
  --connect-mode <MODE>        Connection mode: tunnel-only | auto | direct
                               (default: tunnel-only for new install, auto on legacy upgrade)
  --cluster-token <TOKEN>      Shared cluster authentication token (X-TaskFlow-Cluster-Token)
  --zone <ZONE>                Scheduling zone label (default: default)
  --max-slots <N>              Max concurrent task slots (default: CPU cores clamped 1..64)
  --tags <T1,T2,...>           Comma-separated capability tags (default: Process,Git-Sync,linux)
  --systemd                    Install & enable systemd service taskflow-agent.service
  --start                      Start daemon in background if --systemd is not used
  --uninstall                  Stop and remove service/binaries (preserves data directory)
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

read_toml_string_key() {
  local file="$1"
  local key="$2"
  [[ -f "${file}" ]] || return 0
  if command -v python3 >/dev/null 2>&1; then
    python3 - "${file}" "${key}" <<'PYEOF' 2>/dev/null || true
import re, sys
path, target = sys.argv[1], sys.argv[2]
pat = re.compile(r'^\s*' + re.escape(target) + r'\s*=\s*(?:"((?:\\.|[^"\\])*)"|\x27([^\x27]*)\x27)')
try:
    with open(path, 'r', encoding='utf-8') as f:
        for line in f:
            s = line.lstrip()
            if not s or s.startswith('#'):
                continue
            m = pat.match(line)
            if m:
                if m.group(1) is not None:
                    val = re.sub(r'\\(.)', r'\1', m.group(1))
                else:
                    val = m.group(2)
                sys.stdout.write(val)
                break
except OSError:
    pass
PYEOF
    return 0
  fi
  awk -v key="${key}" '
    /^[[:space:]]*#/ { next }
    {
      line = $0
      if (match(line, "^[[:space:]]*" key "[[:space:]]*=[[:space:]]*\"([^\"]*)\"", m)) {
        val = m[1]
        gsub(/\\"/, "\"", val)
        gsub(/\\\\/, "\\", val)
        printf "%s", val
        exit
      } else if (match(line, "^[[:space:]]*" key "[[:space:]]*=[[:space:]]*\x27([^\x27]*)\x27", m)) {
        printf "%s", m[1]
        exit
      }
    }
  ' "${file}" 2>/dev/null || true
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

  if [[ "${IS_WSL:-0}" -eq 1 && -x /mnt/c/Windows/System32/reg.exe ]]; then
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

is_local_or_private_url() {
  local raw_url="$1"
  local hp host
  hp="${raw_url#*://}"
  hp="${hp##*@}"
  hp="${hp%%/*}"
  hp="${hp%%\?*}"
  if [[ "${hp}" == \[*\]* ]]; then
    host="${hp#\[}"
    host="${host%%\]*}"
  else
    host="${hp%%:*}"
  fi
  host="$(printf '%s' "${host}" | tr '[:upper:]' '[:lower:]')"
  case "${host}" in
    ""|localhost|127.*|::1|10.*|192.168.*|169.254.*|fc*|fd*|fe8*|fe9*|fea*|feb*|*.local|*.localhost)
      return 0
      ;;
    172.*)
      local o2
      o2="$(printf '%s' "${host}" | cut -d. -f2)"
      if [[ "${o2}" =~ ^[0-9]+$ ]] && [[ "${o2}" -ge 16 && "${o2}" -le 31 ]]; then
        return 0
      fi
      ;;
  esac
  return 1
}

curl_control() {
  if is_local_or_private_url "${CONTROL_URL}"; then
    curl --noproxy '*' "$@"
  elif [[ -n "${CONTROL_PROXY:-}" ]]; then
    curl --proxy "${CONTROL_PROXY}" "$@"
  else
    curl "$@"
  fi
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
    echo "[install] Stopping running taskflow-agent (PID ${pid})..."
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

download_from_control() {
  local ver_seg="current"
  if [[ -n "${VERSION}" ]]; then
    ver_seg="${VERSION#v}"
    ver_seg="${ver_seg#V}"
  fi
  local pkg_url="${CONTROL_URL}/internal/v1/updates/packages/${ver_seg}/linux-x86_64/agent"
  local hdr_file="$1"
  local out_bin="$2"
  echo "[install] Fetching taskflow-agent from Control: ${pkg_url}"
  if ! curl_control -fsSL -D "${hdr_file}" -o "${out_bin}" "${pkg_url}"; then
    return 1
  fi
  local sha_hdr
  sha_hdr="$(tr -d '\r' < "${hdr_file}" | grep -i '^x-taskflow-sha256:' | head -n1 | cut -d: -f2- | xargs || true)"
  if [[ -z "${sha_hdr}" ]]; then
    echo "ERROR: Control package response missing X-TaskFlow-Sha256 header." >&2
    return 1
  fi
  verify_sha256 "${out_bin}" "${sha_hdr}"
  echo "[install] Verified Control package SHA256: ${sha_hdr}"
}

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
  if command -v ip >/dev/null 2>&1; then
    local host
    host="$(printf '%s' "${ctrl}" | sed -E 's|^https?://||; s|[:/].*$||')"
    if [[ -n "${host}" && "${host}" != "localhost" && "${host}" != "127.0.0.1" ]]; then
      local src
      src="$(ip route get "${host}" 2>/dev/null | sed -nE 's/.*src ([0-9.]+).*/\1/p' | head -n1 || true)"
      if [[ -n "${src}" ]]; then
        printf '%s\n' "${src}"
        return
      fi
    fi
  fi
  echo "127.0.0.1"
}

has_systemd() {
  [[ -d /run/systemd/system ]] && command -v systemctl >/dev/null 2>&1 && systemctl list-units --type=service >/dev/null 2>&1
}

port_is_free() {
  local p="$1"
  local probe_host="${2:-}"
  if command -v python3 >/dev/null 2>&1; then
    python3 - "${p}" "${probe_host}" <<'PYEOF'
import socket, sys
port = int(sys.argv[1])
probe_host = sys.argv[2].strip() if len(sys.argv) > 2 else ""
hosts = ["127.0.0.1"]
if probe_host and probe_host not in ("127.0.0.1", "localhost", "::1"):
    hosts.append(probe_host)
for h in hosts:
    c = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    c.settimeout(0.2)
    try:
        if c.connect_ex((h, port)) == 0:
            sys.exit(1)
    except OSError:
        pass
    finally:
        c.close()
s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
try:
    s.bind(("0.0.0.0", port))
    s.listen(1)
    sys.exit(0)
except OSError:
    sys.exit(1)
finally:
    s.close()
PYEOF
    return $?
  elif command -v ss >/dev/null 2>&1; then
    if ss -ltn 2>/dev/null | grep -qE "[:.]${p}[[:space:]]"; then
      return 1
    fi
    return 0
  fi
  return 0
}

control_node_os_family() {
  local nodes_json="$1"
  local target_id="$2"
  if [[ -z "${nodes_json}" || -z "${target_id}" ]] || ! command -v python3 >/dev/null 2>&1; then
    return 0
  fi
  python3 - "${nodes_json}" "${target_id}" <<'PYEOF' 2>/dev/null || true
import json, sys
try:
    nodes = json.loads(sys.argv[1])
except Exception:
    sys.exit(0)
target = sys.argv[2]
for n in nodes:
    if n.get("node_id") == target:
        hi = n.get("host_info") or {}
        os_fam = (hi.get("os_family") or "").strip().lower()
        if os_fam:
            print(os_fam)
        break
PYEOF
}

control_endpoint_conflicts() {
  local nodes_json="$1"
  local ep="$2"
  local self_id="${3:-}"
  if [[ -z "${nodes_json}" || -z "${ep}" ]] || ! command -v python3 >/dev/null 2>&1; then
    return 1
  fi
  python3 - "${nodes_json}" "${ep}" "${self_id}" <<'PYEOF' 2>/dev/null
import json, sys
try:
    nodes = json.loads(sys.argv[1])
except Exception:
    sys.exit(1)
target_ep = sys.argv[2].rstrip("/")
self_id = sys.argv[3].strip()
for n in nodes:
    ep = str(n.get("endpoint") or "").rstrip("/")
    nid = str(n.get("node_id") or "")
    if ep == target_ep and (not self_id or nid != self_id):
        sys.exit(0)
sys.exit(1)
PYEOF
}

derive_unique_node_id() {
  local raw_host="$1"
  local adv_ep="$2"
  local base_id
  base_id="$(normalize_node_id "${raw_host}")"
  base_id="$(printf '%s' "${base_id}" | cut -c1-18 | sed -E 's/-+$//')"
  [[ -n "${base_id}" ]] || base_id="node-01"

  local machine_id=""
  for mid_file in /etc/machine-id /var/lib/dbus/machine-id; do
    if [[ -r "${mid_file}" ]]; then
      machine_id="$(tr -d ' \t\r\n' < "${mid_file}" 2>/dev/null || true)"
      [[ -n "${machine_id}" ]] && break
    fi
  done

  local fp="linux|${IS_WSL}|${WSL_DISTRO}|${machine_id}|${adv_ep}"
  local suffix=""
  if command -v sha256sum >/dev/null 2>&1; then
    suffix="$(printf '%s' "${fp}" | sha256sum | awk '{print substr(tolower($1), 1, 6)}')"
  elif command -v shasum >/dev/null 2>&1; then
    suffix="$(printf '%s' "${fp}" | shasum -a 256 | awk '{print substr(tolower($1), 1, 6)}')"
  else
    suffix="$(printf '%06x' "$((RANDOM % 16777215))")"
  fi

  if [[ "${IS_WSL}" -eq 1 ]]; then
    printf '%s-wsl-%s' "${base_id}" "${suffix}"
  else
    printf '%s-%s' "${base_id}" "${suffix}"
  fi
}

print_wsl_loopback_hint() {
  if [[ "${IS_WSL}" -eq 1 && "${CONTROL_URL}" =~ ^https?://(127\.0\.0\.1|localhost|\[::1\])(:[0-9]+)?$ ]]; then
    local gw=""
    if command -v ip >/dev/null 2>&1; then
      gw="$(ip route show default 2>/dev/null | awk '{for(i=1;i<=NF;i++) if($i=="via"){print $(i+1); exit}}' || true)"
    fi
    if [[ -n "${gw}" ]]; then
      echo "[install] WSL TIP: Under WSL2 NAT networking, 127.0.0.1 refers to WSL itself rather than the Windows host." >&2
      echo "[install] WSL TIP: Use the Windows LAN IP or host gateway IP (e.g. http://${gw}:8080)." >&2
    fi
  fi
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --control-url) require_arg "$1" "$#"; CONTROL_URL="$2"; shift 2 ;;
    --install-dir) require_arg "$1" "$#"; INSTALL_DIR="$2"; shift 2 ;;
    --data-dir) require_arg "$1" "$#"; DATA_DIR="$2"; shift 2 ;;
    --user) require_arg "$1" "$#"; TARGET_USER="$2"; shift 2 ;;
    --binary) require_arg "$1" "$#"; BINARY_PATH="$2"; shift 2 ;;
    --version) require_arg "$1" "$#"; VERSION="$2"; shift 2 ;;
    --prerelease) ALLOW_PRERELEASE=1; shift ;;
    --github-repo) require_arg "$1" "$#"; GITHUB_REPO="$2"; shift 2 ;;
    --from-control) FROM_CONTROL=1; shift ;;
    --proxy) require_arg "$1" "$#"; PROXY_URL="$2"; shift 2 ;;
    --node-id) require_arg "$1" "$#"; NODE_ID="$2"; shift 2 ;;
    --node-name) require_arg "$1" "$#"; NODE_NAME="$2"; NODE_NAME_EXPLICIT=1; shift 2 ;;
    --listen-port) require_arg "$1" "$#"; LISTEN_PORT="$2"; LISTEN_PORT_EXPLICIT=1; shift 2 ;;
    --advertise-endpoint) require_arg "$1" "$#"; ADVERTISE_ENDPOINT="$2"; shift 2 ;;
    --connect-mode) require_arg "$1" "$#"; CONNECT_MODE="$2"; CONNECT_MODE_EXPLICIT=1; shift 2 ;;
    --cluster-token) require_arg "$1" "$#"; CLUSTER_TOKEN="$2"; CLUSTER_TOKEN_EXPLICIT=1; shift 2 ;;
    --zone) require_arg "$1" "$#"; ZONE="$2"; shift 2 ;;
    --max-slots) require_arg "$1" "$#"; MAX_SLOTS="$2"; shift 2 ;;
    --tags) require_arg "$1" "$#"; TAGS="$2"; TAGS_EXPLICIT=1; shift 2 ;;
    --systemd) ENABLE_SYSTEMD=1; shift ;;
    --start) START_NOW=1; shift ;;
    --uninstall) UNINSTALL=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option: $1" >&2; usage; exit 1 ;;
  esac
done

if [[ "${UNINSTALL}" -ne 1 && "${ENABLE_SYSTEMD}" -eq 1 ]]; then
  if ! has_systemd; then
    echo "[install] WARNING: systemd is not active in this environment; falling back to background daemon mode (--start)."
    if [[ "${IS_WSL}" -eq 1 ]]; then
      echo "[install] WSL TIP: To enable systemd on WSL2, add '[boot]\\nsystemd=true' to /etc/wsl.conf and run 'wsl --shutdown' on Windows."
    fi
    ENABLE_SYSTEMD=0
    START_NOW=1
  elif [[ "${EUID}" -ne 0 ]]; then
    echo "ERROR: --systemd requires root privileges (re-run with sudo)." >&2
    exit 1
  fi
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
    INSTALL_DIR="/opt/taskflow-agent"
  else
    INSTALL_DIR="${USER_HOME}/.local/taskflow-agent"
  fi
fi
if [[ -z "${DATA_DIR}" ]]; then
  DATA_DIR="${USER_HOME}/.taskflow/agent"
fi

INSTALL_DIR="$(abspath "${INSTALL_DIR}" "${USER_HOME}")"
DATA_DIR="$(abspath "${DATA_DIR}" "${USER_HOME}")"

if [[ "${UNINSTALL}" -eq 1 ]]; then
  UNIT_PATH="/etc/systemd/system/taskflow-agent.service"
  if [[ -f "${UNIT_PATH}" ]]; then
    if [[ "${EUID}" -ne 0 ]]; then
      echo "ERROR: Removing ${UNIT_PATH} requires root (re-run with sudo)." >&2
      exit 1
    fi
    systemctl disable --now taskflow-agent.service >/dev/null 2>&1 || true
    rm -f "${UNIT_PATH}"
    systemctl daemon-reload >/dev/null 2>&1 || true
    echo "[uninstall] Removed systemd unit taskflow-agent.service."
  fi
  stop_pid_file "${DATA_DIR}/agent.pid"
  rm -f "${INSTALL_DIR}/bin/taskflow-agent" "${INSTALL_DIR}/start-agent.sh"
  rmdir "${INSTALL_DIR}/bin" 2>/dev/null || true
  echo "[uninstall] Uninstalled taskflow-agent from ${INSTALL_DIR}."
  echo "[uninstall] Preserved data directory: ${DATA_DIR}"
  exit 0
fi

if [[ -z "${CONTROL_URL}" ]]; then
  echo "ERROR: --control-url is required." >&2
  usage
  exit 1
fi
CONTROL_URL="${CONTROL_URL%/}"

EXISTING_CFG="${INSTALL_DIR}/config/agent.toml"
if [[ "${CONNECT_MODE_EXPLICIT}" -eq 1 ]]; then
  CONNECT_MODE="$(printf '%s' "${CONNECT_MODE}" | tr '[:upper:]' '[:lower:]' | sed -E 's/^[[:space:]]+|[[:space:]]+$//g')"
  case "${CONNECT_MODE}" in
    tunnel-only|auto|direct) ;;
    *)
      echo "ERROR: Invalid --connect-mode '${CONNECT_MODE}' (expected tunnel-only, auto, or direct)." >&2
      exit 1
      ;;
  esac
elif [[ -f "${EXISTING_CFG}" ]]; then
  EXISTING_MODE="$(read_toml_string_key "${EXISTING_CFG}" "connect_mode" | tr '[:upper:]' '[:lower:]' | sed -E 's/^[[:space:]]+|[[:space:]]+$//g')"
  if [[ -n "${EXISTING_MODE}" ]]; then
    case "${EXISTING_MODE}" in
      tunnel-only|auto|direct) CONNECT_MODE="${EXISTING_MODE}" ;;
      *)
        echo "ERROR: Invalid existing connect_mode '${EXISTING_MODE}' in ${EXISTING_CFG} (expected tunnel-only, auto, or direct)." >&2
        exit 1
        ;;
    esac
  else
    CONNECT_MODE="auto"
  fi
else
  CONNECT_MODE="tunnel-only"
fi

PROXY_RESOLVED=0
EFFECTIVE_PROXY=""
AUTO_DETECTED_PROXY=0
CONTROL_PROXY=""

ensure_effective_proxy() {
  if [[ "${PROXY_RESOLVED}" -eq 1 ]]; then
    return 0
  fi
  PROXY_RESOLVED=1
  if [[ -n "${PROXY_URL}" ]]; then
    EFFECTIVE_PROXY="$(normalize_http_proxy "${PROXY_URL}" || printf '%s' "${PROXY_URL}")"
  else
    EFFECTIVE_PROXY="$(detect_system_proxy "https://api.github.com/" || true)"
    if [[ -n "${EFFECTIVE_PROXY}" ]]; then
      AUTO_DETECTED_PROXY=1
    fi
  fi
}

if ! is_local_or_private_url "${CONTROL_URL}"; then
  if [[ -n "${PROXY_URL}" ]]; then
    CONTROL_PROXY="$(normalize_http_proxy "${PROXY_URL}" || printf '%s' "${PROXY_URL}")"
  else
    CONTROL_PROXY="$(detect_system_proxy "${CONTROL_URL}" || true)"
    if [[ -n "${CONTROL_PROXY}" ]]; then
      echo "[install] Auto-detected host system proxy for external Control: ${CONTROL_PROXY}"
    fi
  fi
fi

if ! command -v git >/dev/null 2>&1; then
  echo "ERROR: git executable is required by taskflow-agent." >&2
  exit 1
fi
echo "[install] Git detected: $(git --version)"

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT

SCRIPT_PATH="${BASH_SOURCE[0]:-}"
if [[ -z "${BINARY_PATH}" && -z "${VERSION}" && "${FROM_CONTROL}" -eq 0 && -n "${SCRIPT_PATH}" && -f "${SCRIPT_PATH}" ]]; then
  SCRIPT_DIR="$(cd "$(dirname "${SCRIPT_PATH}")" && pwd)"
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

if [[ -z "${BINARY_PATH}" ]]; then
  CTRL_HDR="${TMP_DIR}/control-pkg.hdr"
  CTRL_BIN="${TMP_DIR}/taskflow-agent-ctrl"
  if download_from_control "${CTRL_HDR}" "${CTRL_BIN}"; then
    BINARY_PATH="${CTRL_BIN}"
  elif [[ "${FROM_CONTROL}" -eq 1 ]]; then
    print_wsl_loopback_hint
    echo "ERROR: --from-control failed: Control could not provide linux-x86_64 agent binary." >&2
    exit 1
  else
    echo "[install] Control package unavailable; falling back to GitHub Releases (${GITHUB_REPO})..."
  fi
fi

if [[ -z "${BINARY_PATH}" ]]; then
  ensure_effective_proxy
  if [[ "${AUTO_DETECTED_PROXY}" -eq 1 && -n "${EFFECTIVE_PROXY}" ]]; then
    echo "[install] Auto-detected host system proxy for GitHub downloads: ${EFFECTIVE_PROXY}"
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

  ARTIFACT_LINE="$(json_extract_artifact "${MANIFEST_JSON}" "linux-x86_64" "agent" || true)"
  if [[ -z "${ARTIFACT_LINE}" ]]; then
    echo "ERROR: Missing linux-x86_64 agent artifact in release-manifest.json." >&2
    exit 1
  fi
  IFS=$'\t' read -r DL_VER DL_URL DL_SHA256 <<< "${ARTIFACT_LINE}"
  echo "[install] Downloading taskflow-agent v${DL_VER} from GitHub Releases..."
  DL_BIN="${TMP_DIR}/taskflow-agent"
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

RAW_HOST="$(hostname 2>/dev/null || echo 'node-01')"
BARE_HOST_ID="$(normalize_node_id "${RAW_HOST}")"

# Stop any running agent instance before checking port availability so reinstall/upgrade keeps its bound port.
if [[ "${EUID}" -eq 0 ]] && command -v systemctl >/dev/null 2>&1 && systemctl is-active --quiet taskflow-agent.service 2>/dev/null; then
  systemctl stop taskflow-agent.service >/dev/null 2>&1 || true
fi
stop_pid_file "${DATA_DIR}/agent.pid"

if [[ "${CLUSTER_TOKEN_EXPLICIT}" -eq 0 && -f "${EXISTING_CFG}" ]]; then
  EXISTING_TOKEN="$(read_toml_string_key "${EXISTING_CFG}" "cluster_token")"
  if [[ -n "${EXISTING_TOKEN}" ]]; then
    CLUSTER_TOKEN="${EXISTING_TOKEN}"
  fi
fi

EXISTING_NODES_JSON=""
if [[ "${CONNECT_MODE}" != "tunnel-only" || ( -z "${NODE_ID}" && -f "${EXISTING_CFG}" ) ]]; then
  EXISTING_NODES_JSON="$(curl_control -sf --max-time 3 "${CONTROL_URL}/api/v1/nodes" 2>/dev/null || true)"
fi

EXISTING_NODE_ID=""
if [[ -z "${NODE_ID}" && -f "${EXISTING_CFG}" ]]; then
  EXISTING_NODE_ID="$(read_toml_string_key "${EXISTING_CFG}" "node_id")"
  if [[ -n "${EXISTING_NODE_ID}" ]]; then
    if [[ "${IS_WSL}" -eq 1 && "${EXISTING_NODE_ID}" == "${BARE_HOST_ID}" ]]; then
      echo "[install] Migrating legacy bare-hostname node_id '${EXISTING_NODE_ID}' on WSL to a unique WSL node_id."
      EXISTING_NODE_ID=""
    else
      reg_os="$(control_node_os_family "${EXISTING_NODES_JSON}" "${EXISTING_NODE_ID}")"
      if [[ "${reg_os}" == "windows" ]]; then
        echo "[install] Existing node_id '${EXISTING_NODE_ID}' is registered by a Windows node on Control; generating a distinct Linux/WSL node_id."
        EXISTING_NODE_ID=""
      fi
    fi
  fi
fi

SELF_NODE_ID="${EXISTING_NODE_ID}"
if [[ -n "${NODE_ID}" ]]; then
  SELF_NODE_ID="$(normalize_node_id "${NODE_ID}")"
fi

if [[ "${CONNECT_MODE}" == "tunnel-only" ]]; then
  if [[ -z "${NODE_ID}" ]]; then
    if [[ -n "${EXISTING_NODE_ID}" ]]; then
      NODE_ID="${EXISTING_NODE_ID}"
    else
      NODE_ID="$(derive_unique_node_id "${RAW_HOST}" "tunnel")"
    fi
  else
    NODE_ID="$(normalize_node_id "${NODE_ID}")"
  fi
  LISTEN_ADDR="127.0.0.1:0"
  if [[ -z "${ADVERTISE_ENDPOINT}" ]]; then
    ADVERTISE_ENDPOINT="tunnel://${NODE_ID}"
  else
    ADVERTISE_ENDPOINT="${ADVERTISE_ENDPOINT%/}"
  fi
else
  OUTBOUND_IP="$(probe_ip "${CONTROL_URL}")"

  if [[ "${LISTEN_PORT_EXPLICIT}" -eq 0 && -f "${EXISTING_CFG}" ]]; then
    EXISTING_PORT="$(grep -E '^[[:space:]]*listen_addr[[:space:]]*=' "${EXISTING_CFG}" | head -n1 | sed -nE 's/.*:([0-9]+)"[[:space:]]*$/\1/p' || true)"
    if [[ -n "${EXISTING_PORT}" && "${EXISTING_PORT}" =~ ^[1-9][0-9]*$ ]]; then
      if [[ "${IS_WSL}" -eq 1 && "${EXISTING_PORT}" == "8081" ]]; then
        echo "[install] Migrating existing WSL agent port from 8081 to 8082 to avoid colliding with Windows host."
        LISTEN_PORT="8082"
      else
        LISTEN_PORT="${EXISTING_PORT}"
      fi
    fi
  fi

  port_has_conflict() {
    local p="$1"
    if ! port_is_free "${p}" "${OUTBOUND_IP}"; then
      return 0
    fi
    if [[ -z "${ADVERTISE_ENDPOINT}" ]] && control_endpoint_conflicts "${EXISTING_NODES_JSON}" "http://${OUTBOUND_IP}:${p}" "${SELF_NODE_ID}"; then
      return 0
    fi
    return 1
  }

  if port_has_conflict "${LISTEN_PORT}"; then
    if [[ "${LISTEN_PORT_EXPLICIT}" -eq 0 ]] || [[ "${IS_WSL}" -eq 1 && "${LISTEN_PORT}" == "8081" ]]; then
      if [[ "${LISTEN_PORT_EXPLICIT}" -eq 1 && "${IS_WSL}" -eq 1 && "${LISTEN_PORT}" == "8081" ]]; then
        echo "[install] WARNING: Explicit port 8081 on WSL conflicts with another service/Windows host agent; auto-selecting an available port."
      fi
      start_port=8081
      if [[ "${IS_WSL}" -eq 1 ]]; then
        start_port=8082
      fi
      found_port=0
      for cand_port in $(seq "${start_port}" 8099); do
        if ! port_has_conflict "${cand_port}"; then
          echo "[install] Port ${LISTEN_PORT} conflicts locally or on Control; selected available port ${cand_port}."
          LISTEN_PORT="${cand_port}"
          found_port=1
          break
        fi
      done
      if [[ "${found_port}" -eq 0 ]]; then
        echo "[install] WARNING: No free non-conflicting port found in ${start_port}..8099; continuing with port ${LISTEN_PORT}." >&2
      fi
    fi
  fi

  LISTEN_ADDR="0.0.0.0:${LISTEN_PORT}"
  if [[ -z "${ADVERTISE_ENDPOINT}" ]]; then
    ADVERTISE_ENDPOINT="http://${OUTBOUND_IP}:${LISTEN_PORT}"
  else
    ADVERTISE_ENDPOINT="${ADVERTISE_ENDPOINT%/}"
  fi

  if [[ -z "${NODE_ID}" ]]; then
    if [[ -n "${EXISTING_NODE_ID}" ]]; then
      NODE_ID="${EXISTING_NODE_ID}"
    else
      NODE_ID="$(derive_unique_node_id "${RAW_HOST}" "${ADVERTISE_ENDPOINT}")"
    fi
  else
    NODE_ID="$(normalize_node_id "${NODE_ID}")"
  fi
fi

if [[ "${NODE_NAME_EXPLICIT}" -eq 0 && -z "${NODE_NAME}" && -f "${EXISTING_CFG}" ]]; then
  EXISTING_NODE_NAME="$(read_toml_string_key "${EXISTING_CFG}" "node_name")"
  if [[ -n "${EXISTING_NODE_NAME}" ]]; then
    NODE_NAME="${EXISTING_NODE_NAME}"
  fi
fi

if [[ -z "${NODE_NAME}" ]]; then
  if [[ "${IS_WSL}" -eq 1 ]]; then
    if [[ -n "${WSL_DISTRO}" ]]; then
      NODE_NAME="${RAW_HOST} (WSL ${WSL_DISTRO})"
    else
      NODE_NAME="${RAW_HOST} (WSL)"
    fi
  else
    NODE_NAME="${RAW_HOST}"
  fi
fi

if [[ -z "${MAX_SLOTS}" ]]; then
  CORES="$(nproc 2>/dev/null || echo 4)"
  if (( CORES < 1 )); then CORES=1; fi
  if (( CORES > 64 )); then CORES=64; fi
  MAX_SLOTS="${CORES}"
fi

WS_DIR="${DATA_DIR}/workspaces/${NODE_ID}"
UPDATE_STATE_DIR="${DATA_DIR}/updates/state"
mkdir -p "${INSTALL_DIR}/bin" "${INSTALL_DIR}/config" "${WS_DIR}" "${DATA_DIR}/logs" "${UPDATE_STATE_DIR}"

TARGET_BIN="${INSTALL_DIR}/bin/taskflow-agent"
if [[ ! -e "${TARGET_BIN}" || ! "${BINARY_PATH}" -ef "${TARGET_BIN}" ]]; then
  cp "${BINARY_PATH}" "${TARGET_BIN}.tmp"
  chmod +x "${TARGET_BIN}.tmp"
  mv -f "${TARGET_BIN}.tmp" "${TARGET_BIN}"
else
  chmod +x "${TARGET_BIN}"
fi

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

WS_TOML="$(escape_toml "${WS_DIR}")"
UPDATE_STATE_TOML="$(escape_toml "${UPDATE_STATE_DIR}")"
NODE_ID_TOML="$(escape_toml "${NODE_ID}")"
NODE_NAME_TOML="$(escape_toml "${NODE_NAME}")"
CTRL_TOML="$(escape_toml "${CONTROL_URL}")"
ADV_TOML="$(escape_toml "${ADVERTISE_ENDPOINT}")"
ZONE_TOML="$(escape_toml "${ZONE}")"
LISTEN_ADDR_TOML="$(escape_toml "${LISTEN_ADDR}")"
CONNECT_MODE_TOML="$(escape_toml "${CONNECT_MODE}")"
CLUSTER_TOKEN_LINE=""
if [[ -n "${CLUSTER_TOKEN}" ]]; then
  CLUSTER_TOKEN_TOML="$(escape_toml "${CLUSTER_TOKEN}")"
  CLUSTER_TOKEN_LINE=$'\n'"cluster_token = \"${CLUSTER_TOKEN_TOML}\""
fi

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
safepoint_interval_secs = 10${CLUSTER_TOKEN_LINE}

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
workspace_root = "${WS_TOML}"${CLUSTER_TOKEN_LINE}

[modules.agent-rpc]
enabled = true

[modules.agent-rpc.config]
listen_addr = "${LISTEN_ADDR_TOML}"
connect_mode = "${CONNECT_MODE_TOML}"
control_url = "${CTRL_TOML}"
node_id = "${NODE_ID_TOML}"
update_state_dir = "${UPDATE_STATE_TOML}"${CLUSTER_TOKEN_LINE}

[messaging]
default_queue_capacity = 128
per_shard_capacity = 64
publish_when_full = "reject"

[shutdown]
grace_period_secs = 30
EOF
chmod 600 "${INSTALL_DIR}/config/agent.toml"

cat > "${INSTALL_DIR}/start-agent.sh" <<EOF
#!/usr/bin/env bash
set -euo pipefail
cd "${INSTALL_DIR}"
exec "${TARGET_BIN}" --config "${INSTALL_DIR}/config/agent.toml"
EOF
chmod +x "${INSTALL_DIR}/start-agent.sh"

if [[ "${EUID}" -eq 0 && "${RUN_USER}" != "root" ]]; then
  chown -R "${RUN_USER}:${RUN_GROUP}" "${INSTALL_DIR}" "${DATA_DIR}"
  chmod 600 "${INSTALL_DIR}/config/agent.toml"
fi

echo "[install] Configured node '${NODE_ID}':"
echo "  Binary     : ${TARGET_BIN}"
echo "  Config     : ${INSTALL_DIR}/config/agent.toml"
echo "  Data dir   : ${DATA_DIR}"
echo "  Workspaces : ${WS_DIR}"
echo "  Control    : ${CONTROL_URL}"
echo "  Advertise  : ${ADVERTISE_ENDPOINT} (owner=${RUN_USER}:${RUN_GROUP})"

if [[ "${ENABLE_SYSTEMD}" -eq 1 ]]; then
  UNIT_PATH="/etc/systemd/system/taskflow-agent.service"
  cat > "${UNIT_PATH}" <<EOF
[Unit]
Description=TaskFlow Worker Agent (${NODE_ID})
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=${RUN_USER}
Group=${RUN_GROUP}
Environment=HOME=${USER_HOME}
Environment=RUST_LOG=info,taskflow_agent=info,modorch=info
WorkingDirectory=${INSTALL_DIR}
ExecStart="${TARGET_BIN}" --config "${INSTALL_DIR}/config/agent.toml" --hosting-mode systemd
Restart=always
RestartSec=3
KillSignal=SIGTERM
TimeoutStopSec=40

[Install]
WantedBy=multi-user.target
EOF
  systemctl daemon-reload
  systemctl enable taskflow-agent.service
  systemctl restart taskflow-agent.service
  echo "[install] Systemd service taskflow-agent.service enabled and started."
elif [[ "${START_NOW}" -eq 1 ]]; then
  if [[ "${EUID}" -eq 0 && "${RUN_USER}" != "root" ]]; then
    if command -v runuser >/dev/null 2>&1; then
      runuser -u "${RUN_USER}" -- env HOME="${USER_HOME}" bash -c \
        'nohup "$1" --config "$2" >"$3" 2>&1 & echo $! > "$4"' _ \
        "${TARGET_BIN}" "${INSTALL_DIR}/config/agent.toml" "${DATA_DIR}/logs/agent.log" "${DATA_DIR}/agent.pid"
    else
      su -s /bin/bash "${RUN_USER}" -c \
        'HOME="$1" nohup "$2" --config "$3" >"$4" 2>&1 & echo $! > "$5"' _ \
        "${USER_HOME}" "${TARGET_BIN}" "${INSTALL_DIR}/config/agent.toml" "${DATA_DIR}/logs/agent.log" "${DATA_DIR}/agent.pid"
    fi
    AGENT_PID="$(cat "${DATA_DIR}/agent.pid")"
  else
    nohup "${TARGET_BIN}" --config "${INSTALL_DIR}/config/agent.toml" \
      >"${DATA_DIR}/logs/agent.log" 2>&1 &
    AGENT_PID=$!
    echo "${AGENT_PID}" > "${DATA_DIR}/agent.pid"
  fi
  echo "[install] Started background agent (PID ${AGENT_PID}, owner=${RUN_USER})."
fi

if [[ "${ENABLE_SYSTEMD}" -eq 1 || "${START_NOW}" -eq 1 ]]; then
  confirmed=0
  heartbeat_seen=0
  for _ in $(seq 1 30); do
    nodes_json="$(curl_control -sf --max-time 3 "${CONTROL_URL}/api/v1/nodes" 2>/dev/null || true)"
    if [[ -n "${nodes_json}" ]]; then
      if command -v python3 >/dev/null 2>&1; then
        rc=0
        python3 - "${nodes_json}" "${NODE_ID}" "${CONNECT_MODE}" <<'PYEOF' >/dev/null 2>&1 || rc=$?
import json, sys
nodes = json.loads(sys.argv[1])
target, mode = sys.argv[2], sys.argv[3]
node = next((n for n in nodes if n.get("node_id") == target), None)
if not node or node.get("admin_status") != "ONLINE" or node.get("health_status") != "HEALTHY":
    sys.exit(1)
if mode == "tunnel-only":
    tun_ok = bool(node.get("tunnel_connected")) or str(node.get("connection_mode", "")).upper() == "TUNNEL"
    sys.exit(0 if tun_ok else 2)
sys.exit(0)
PYEOF
        if [[ "${rc}" -eq 0 ]]; then
          confirmed=1
          break
        elif [[ "${rc}" -eq 2 ]]; then
          heartbeat_seen=1
        fi
      elif grep -Fq "\"node_id\":\"${NODE_ID}\"" <<< "${nodes_json}"; then
        heartbeat_seen=1
        if [[ "${CONNECT_MODE}" != "tunnel-only" ]] || grep -Fq '"tunnel_connected":true' <<< "${nodes_json}" || grep -Fq '"connection_mode":"TUNNEL"' <<< "${nodes_json}"; then
          confirmed=1
          break
        fi
      fi
    fi
    sleep 0.5
  done
  if [[ "${confirmed}" -eq 1 ]]; then
    if [[ "${CONNECT_MODE}" == "tunnel-only" ]]; then
      echo "[install] Node '${NODE_ID}' confirmed ONLINE/HEALTHY with reverse tunnel connected on Control (${CONTROL_URL})."
    else
      echo "[install] Node '${NODE_ID}' confirmed ONLINE/HEALTHY on Control (${CONTROL_URL})."
    fi
  elif [[ "${heartbeat_seen}" -eq 1 && "${CONNECT_MODE}" == "tunnel-only" ]]; then
    echo "[install] WARNING: Node '${NODE_ID}' registered ONLINE/HEALTHY via heartbeat, but reverse tunnel is not yet connected to ${CONTROL_URL} (check WebSocket path, reverse proxy, or cluster_token in ${DATA_DIR}/logs/agent.log)."
  else
    print_wsl_loopback_hint
    echo "[install] WARNING: Node '${NODE_ID}' not yet ONLINE/HEALTHY on ${CONTROL_URL}/api/v1/nodes (check logs at ${DATA_DIR}/logs/agent.log)."
  fi
else
  echo "[install] Run '${INSTALL_DIR}/start-agent.sh' to start and auto-register."
fi
