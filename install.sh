#!/usr/bin/env bash
set -Eeuo pipefail

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
CYAN='\033[0;36m'
BOLD='\033[1m'
NC='\033[0m'

APP_NAME="xboard-node"
INSTALL_ROOT="/etc/xboard-node"
BACKUP_DIR="${INSTALL_ROOT}/backups"
INSTALL_META="${INSTALL_ROOT}/install-meta.json"
CONFIG_FILE="${INSTALL_ROOT}/config.yml"
CREDENTIALS_FILE="${INSTALL_ROOT}/credentials.env"
BINARY_PATH="/usr/local/bin/xboard-node"
SERVICE_NAME="xboard-node.service"
SERVICE_PATH="/etc/systemd/system/${SERVICE_NAME}"
CLI_PATH="/usr/local/bin/xbctl"
INSTALLER_COPY_PATH="${INSTALL_ROOT}/install.sh"
CLI_BINARY_SOURCE=""
DEFAULT_HEALTH_PORT=65530
DEFAULT_KERNEL="singbox"
DEFAULT_MODE="node"
DEFAULT_ACTION="install"
DEFAULT_RELEASE_VERSION="v1.14.0-lzamq.1"
DEFAULT_LOG_LEVEL="info"
DEFAULT_KERNEL_LOG_LEVEL="warn"
DEFAULT_DOWNLOAD_BASE="https://github.com/LzamQ77/Xboard-Node-Releases/releases"

ACTION="${DEFAULT_ACTION}"
MODE=""
PANEL_URL=""
TOKEN=""
NODE_ID=""
NODE_TYPE=""
MACHINE_ID=""
KERNEL_TYPE="${DEFAULT_KERNEL}"
RELEASE_VERSION="${DEFAULT_RELEASE_VERSION}"
HEALTH_PORT="${DEFAULT_HEALTH_PORT}"
HEALTH_ENABLED=1
RUNTIME_GOMEMLIMIT=""
RUNTIME_GOGC=""
BINARY_SOURCE=""
CLI_BINARY_SOURCE=""
FORCE_RECONFIGURE=0
PURGE=0
YES=0
ARCH=""
OS=""
CURRENT_STATE="fresh"
TMP_DIR=""
BACKUP_PATH=""
ROLLBACK_ARMED=0
FRESH_DIR_CREATED=0
BINARY_STAGE=""
SERVICE_EXISTED=0
CLEANUP_DONE=0

log_info()  { echo -e "${GREEN}[INFO]${NC} $1"; }
log_warn()  { echo -e "${YELLOW}[WARN]${NC} $1"; }
log_error() { echo -e "${RED}[ERROR]${NC} $1"; }
log_step()  { echo -e "${CYAN}[STEP]${NC} ${BOLD}$1${NC}"; }

cleanup_tmp() {
    if [ "$CLEANUP_DONE" -eq 1 ]; then
        return
    fi
    CLEANUP_DONE=1
    if [ -n "$BINARY_STAGE" ]; then rm -rf -- "$BINARY_STAGE"; fi
    if [ -n "$TMP_DIR" ] && [ -d "$TMP_DIR" ]; then
        rm -rf "$TMP_DIR"
    fi
}

load_health_port_from_config() {
    local cfg_path="$1"
    if [ ! -f "$cfg_path" ]; then
        return
    fi
    local parsed
    if [ -x "$CLI_PATH" ]; then
        parsed=$("$CLI_PATH" config health-port --config "$cfg_path" 2>/dev/null)
    else
        parsed=$(grep -m1 'health_port:' "$cfg_path" 2>/dev/null | sed 's/.*health_port:[[:space:]]*//' | tr -cd '0-9')
    fi
    if [ -n "$parsed" ] && [ "$parsed" -ge 0 ] 2>/dev/null; then
        HEALTH_PORT="$parsed"
        if [ "$HEALTH_PORT" -eq 0 ]; then
            HEALTH_ENABLED=0
        else
            HEALTH_ENABLED=1
        fi
    fi
}

rollback_install() {
    log_warn "Rolling back installation"
    if [ "$ACTION" = upgrade ]; then
        systemctl stop "$SERVICE_NAME" || return 1
        replace_programs "$BACKUP_PATH" || return 1
        systemctl start "$SERVICE_NAME" && wait_for_health
        return
    fi
    if [ "$CURRENT_STATE" = fresh ]; then
        systemctl disable --now "$SERVICE_NAME" >/dev/null 2>&1 || true
        rm -f -- "$INSTALLER_COPY_PATH"
        if [ -L /usr/bin/xbctl ] && [ "$(readlink /usr/bin/xbctl)" = "$CLI_PATH" ]; then rm -f /usr/bin/xbctl; fi
    fi
    if [ -n "$BACKUP_PATH" ] && [ -d "$BACKUP_PATH" ]; then
        if [ -f "$BACKUP_PATH/xboard-node" ]; then
            install -m 755 "$BACKUP_PATH/xboard-node" "$BINARY_PATH"
        else
            rm -f "$BINARY_PATH"
        fi
        if [ -f "$BACKUP_PATH/config.yml" ]; then
            install -m 600 "$BACKUP_PATH/config.yml" "$CONFIG_FILE"
        else
            rm -f "$CONFIG_FILE"
        fi
        if [ -f "$BACKUP_PATH/credentials.env" ]; then
            install -m 600 "$BACKUP_PATH/credentials.env" "$CREDENTIALS_FILE"
        else
            rm -f "$CREDENTIALS_FILE"
        fi
        if [ -f "$BACKUP_PATH/install-meta.json" ]; then
            install -m 644 "$BACKUP_PATH/install-meta.json" "$INSTALL_META"
        else
            rm -f "$INSTALL_META"
        fi
        if [ -f "$BACKUP_PATH/xbctl" ]; then
            install -m 755 "$BACKUP_PATH/xbctl" "$CLI_PATH"
        else
            rm -f "$CLI_PATH"
        fi
        if [ -f "$BACKUP_PATH/${SERVICE_NAME}" ]; then
            install -m 644 "$BACKUP_PATH/${SERVICE_NAME}" "$SERVICE_PATH"
        else
            rm -f "$SERVICE_PATH"
        fi
    fi
    load_health_port_from_config "$CONFIG_FILE"
    systemctl daemon-reload || true
    if [ "$SERVICE_EXISTED" -eq 1 ] || [ -f "$SERVICE_PATH" ]; then
        systemctl reset-failed "$SERVICE_NAME" >/dev/null 2>&1 || true
        systemctl restart "$SERVICE_NAME" >/dev/null 2>&1 || true
        if ! wait_for_health; then
            log_error "Rollback completed but restored service did not become healthy"
            show_recent_logs
            return 1
        fi
    else
        systemctl disable "$SERVICE_NAME" >/dev/null 2>&1 || true
    fi
    log_warn "Rollback complete"
}

on_exit() {
    local exit_code=$?
    trap - EXIT HUP INT TERM
    set +e
    if [ "$exit_code" -ne 0 ] && [ "$ROLLBACK_ARMED" -eq 1 ]; then
        rollback_install || log_error "Rollback failed. Inspect the service and backup: $BACKUP_PATH"
    fi
    if [ "$exit_code" -ne 0 ] && [ "$FRESH_DIR_CREATED" -eq 1 ]; then
        # Only remove directories created by this attempt, and only if empty.
        if [ -n "$BACKUP_PATH" ]; then rmdir -- "$BACKUP_PATH" 2>/dev/null; fi
        rmdir -- "$BACKUP_DIR" "$INSTALL_ROOT" 2>/dev/null
    fi
    cleanup_tmp
}
trap on_exit EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

usage() {
    cat <<'HELP'

  xboard-node Installer

  ACTIONS:
    install      Install or reconcile the configured deployment (default)
    upgrade      Upgrade binary and restart service
    uninstall    Remove installed service and binary (config kept unless --purge)
    status       Show current installation status
    help         Show this help

  MODES (auto-detected from --node-id or --machine-id if omitted):
    --mode node      Panel single-node mode (default)
    --mode machine   Panel machine mode

  REQUIRED FOR NODE MODE:
    --panel, -a      Panel URL
    --token, -t      Panel server token (prompted if omitted on a terminal)
    --node-id, -n    Node ID

  REQUIRED FOR MACHINE MODE:
    --panel, -a       Panel URL
    --token, -t       Machine token (prompted if omitted on a terminal)
    --machine-id      Machine ID

  OPTIONAL:
    --node-type, -T     Explicit node type for node mode
    --kernel, -k        singbox or xray (default: singbox)
    --version           Fixed release tag (default: this installer); latest resolves once
    --binary            Use a local xboard-node binary path instead of downloading
    --xbctl-binary      Use a local xbctl binary path instead of downloading
    --health-port       Local health port (default: 65530, use 0 to disable)
    --gomemlimit        Runtime GOMEMLIMIT value, e.g. 256MiB
    --gogc              Runtime GOGC value, e.g. 50
    --force-reconfigure Explicitly allow install to reconfigure an existing deployment
    --purge             With uninstall, delete /etc/xboard-node too
    --yes, -y           Non-interactive confirmation for destructive operations

  EXAMPLES:
    sudo bash install.sh --panel https://panel.example.com --token TOKEN --node-id 1
    sudo bash install.sh --panel https://panel.example.com --token TOKEN --machine-id 1
    sudo bash install.sh upgrade
    sudo bash install.sh uninstall --purge --yes

HELP
}

parse_args() {
    local positional=()
    while [ $# -gt 0 ]; do
        case "$1" in
            install|upgrade|uninstall|status|help)
                ACTION="$1"
                shift
                ;;
            --mode)
                MODE="$2"
                shift 2
                ;;
            --panel|-a|--api)
                PANEL_URL="$2"
                shift 2
                ;;
            --token|-t)
                TOKEN="$2"
                shift 2
                ;;
            --node-id|-n)
                NODE_ID="$2"
                shift 2
                ;;
            --node-type|-T)
                NODE_TYPE="$2"
                shift 2
                ;;
            --machine-id)
                MACHINE_ID="$2"
                shift 2
                ;;
            --kernel|-k)
                KERNEL_TYPE="$2"
                shift 2
                ;;
            --version)
                RELEASE_VERSION="$2"
                shift 2
                ;;
            --binary)
                BINARY_SOURCE="$2"
                shift 2
                ;;
            --xbctl-binary)
                CLI_BINARY_SOURCE="$2"
                shift 2
                ;;
            --health-port)
                HEALTH_PORT="$2"
                shift 2
                ;;
            --gomemlimit)
                RUNTIME_GOMEMLIMIT="$2"
                shift 2
                ;;
            --gogc)
                RUNTIME_GOGC="$2"
                shift 2
                ;;
            --force-reconfigure)
                FORCE_RECONFIGURE=1
                shift
                ;;
            --purge)
                PURGE=1
                shift
                ;;
            --yes|-y)
                YES=1
                shift
                ;;
            --help|-h)
                ACTION="help"
                shift
                ;;
            *)
                positional+=("$1")
                shift
                ;;
        esac
    done

    if [ ${#positional[@]} -gt 0 ] && [ "$ACTION" = "install" ]; then
        ACTION="${positional[0]}"
    fi

    case "$KERNEL_TYPE" in
        singbox|SingBox|SINGBOX) KERNEL_TYPE="singbox" ;;
        xray|Xray|XRAY) KERNEL_TYPE="xray" ;;
        *) ;;
    esac

    if ! [[ "$RELEASE_VERSION" =~ ^[A-Za-z0-9][A-Za-z0-9._+-]{0,95}$ ]]; then
        log_error "Invalid release version"
        exit 1
    fi

    # Auto-detect mode from arguments when --mode is not specified.
    if [ -z "$MODE" ]; then
        if [ -n "$MACHINE_ID" ]; then
            MODE="machine"
        else
            MODE="node"
        fi
    fi

    case "$MODE" in
        node|machine) ;;
        *)
            log_error "Unsupported mode: $MODE"
            usage
            exit 1
            ;;
    esac
}

check_root() {
    if [ "$(id -u)" -ne 0 ]; then
        log_error "Please run as root or with sudo"
        exit 1
    fi
}

detect_arch() {
    local raw
    raw=$(uname -m)
    case "$raw" in
        x86_64|amd64) ARCH="amd64" ;;
        aarch64|arm64) ARCH="arm64" ;;
        *)
            log_error "Unsupported architecture: $raw"
            exit 1
            ;;
    esac
}

detect_os() {
    if [ -f /etc/os-release ]; then
        . /etc/os-release
        OS="$ID"
    else
        OS="unknown"
    fi
}

ensure_systemd() {
    if ! command -v systemctl >/dev/null 2>&1; then
        log_error "systemd is required for this installer"
        exit 1
    fi
    if [ ! -d /run/systemd/system ]; then
        log_error "This host does not appear to be running systemd"
        exit 1
    fi
}

run_with_retry() {
    local attempts="$1"
    local delay="$2"
    shift 2
    local i=1
    while [ "$i" -le "$attempts" ]; do
        if "$@"; then
            return 0
        fi
        if [ "$i" -lt "$attempts" ]; then
            log_warn "Command failed, retrying in ${delay}s: $*"
            sleep "$delay"
        fi
        i=$((i + 1))
    done
    return 1
}

install_dependencies() {
    local packages=() tool
    command -v curl >/dev/null || packages+=(curl)
    command -v flock >/dev/null || packages+=(util-linux)
    command -v awk >/dev/null || packages+=(gawk)
    for tool in sha256sum mktemp cp install chmod realpath ln; do
        if ! command -v "$tool" >/dev/null; then packages+=(coreutils); break; fi
    done
    if [ ! -s /etc/ssl/certs/ca-certificates.crt ] && [ ! -s /etc/pki/tls/certs/ca-bundle.crt ]; then
        packages+=(ca-certificates)
    fi
    [ "${#packages[@]}" -gt 0 ] || return 0
    case "$OS" in
        ubuntu|debian)
            DEBIAN_FRONTEND=noninteractive run_with_retry 3 3 apt-get update -qq
            DEBIAN_FRONTEND=noninteractive run_with_retry 3 3 apt-get -o DPkg::Lock::Timeout=30 \
                -o Dpkg::Options::=--force-confold --no-install-recommends --no-remove --reinstall install -y "${packages[@]}"
            ;;
        centos|rhel|rocky|almalinux|fedora)
            if command -v dnf >/dev/null; then
                run_with_retry 3 3 dnf install -y "${packages[@]}"
            else
                run_with_retry 3 3 yum install -y "${packages[@]}"
            fi
            ;;
        *)
            log_error "Missing installation prerequisites on ${OS}: ${packages[*]}"
            return 1
            ;;
    esac
}

ensure_dirs() {
    if [ "$CURRENT_STATE" = fresh ]; then
        mkdir -m 700 "$INSTALL_ROOT"
        FRESH_DIR_CREATED=1
    else
        mkdir -p "$INSTALL_ROOT"
        chmod 700 "$INSTALL_ROOT"
    fi
    mkdir -p "$BACKUP_DIR"
}

validate_positive_int() {
    local label="$1"
    local value="$2"
    if ! [[ "$value" =~ ^[0-9]+$ ]] || [ "$value" -le 0 ]; then
        log_error "${label} must be a positive integer, got: ${value}"
        exit 1
    fi
}

validate_install_request() {
    if [ -z "$PANEL_URL" ]; then
        log_error "Panel URL is required"
        exit 1
    fi
    if [ -z "$TOKEN" ]; then
        if [ -t 0 ]; then
            read -r -s -p "Panel token: " TOKEN
            printf '\n'
        fi
        if [ -z "$TOKEN" ]; then log_error "Token is required"; exit 1; fi
    fi
    if [[ "$TOKEN" == *$'\n'* || "$TOKEN" == *$'\r'* ]]; then
        log_error "Invalid token: expected one line"
        exit 1
    fi
    if ! [[ "$HEALTH_PORT" =~ ^[0-9]+$ ]]; then
        log_error "health-port must be a non-negative integer"
        exit 1
    fi
    if [ "$HEALTH_PORT" -eq 0 ]; then
        HEALTH_ENABLED=0
    fi
    case "$KERNEL_TYPE" in
        singbox|xray) ;;
        *)
            log_error "Kernel must be singbox or xray"
            exit 1
            ;;
    esac
    case "$MODE" in
        node)
            validate_positive_int "Node ID" "$NODE_ID"
            ;;
        machine)
            validate_positive_int "Machine ID" "$MACHINE_ID"
            ;;
    esac
}

detect_current_state() {
    local has_binary=0 has_config=0 has_service=0
    [ -x "$BINARY_PATH" ] && has_binary=1
    [ -f "$CONFIG_FILE" ] && has_config=1
    [ -f "$SERVICE_PATH" ] && has_service=1

    if [ "$has_binary" -eq 1 ] && [ "$has_config" -eq 1 ] && [ "$has_service" -eq 1 ]; then
        CURRENT_STATE="installed"
        return
    fi
    local path state
    for path in "$INSTALL_ROOT" "$BINARY_PATH" "$CLI_PATH" /usr/bin/xbctl "$SERVICE_PATH" "${SERVICE_PATH}.d"; do
        if [ -e "$path" ] || [ -L "$path" ]; then
            CURRENT_STATE="partial"
            return
        fi
    done
    state=$(systemctl show --property=LoadState --value "$SERVICE_NAME") || [ "$?" -eq 4 ] || return 1
    case "$state" in
        not-found) CURRENT_STATE="fresh" ;;
        "") log_error "Cannot determine whether a systemd unit already exists"; return 1 ;;
        *) CURRENT_STATE="partial" ;;
    esac
}

require_reconfigure_confirmation() {
    if [ "$CURRENT_STATE" != "fresh" ] && [ "$FORCE_RECONFIGURE" -eq 0 ]; then
        log_error "Existing Node files or service found. Use upgrade for an installed service; use --force-reconfigure only for an intentional configuration change."
        exit 1
    fi
}

pin_latest_release() {
    local url prefix="${DEFAULT_DOWNLOAD_BASE}/tag/"
    url=$(curl --proto '=https' --proto-redir '=https' --fail --silent --show-error --location \
        --head --retry 3 --connect-timeout 15 --output /dev/null --write-out '%{url_effective}' \
        "${DEFAULT_DOWNLOAD_BASE}/latest")
    RELEASE_VERSION=${url#"$prefix"}
    if [ "$RELEASE_VERSION" = "$url" ] || ! [[ "$RELEASE_VERSION" =~ ^v[0-9][A-Za-z0-9._+-]{0,94}$ ]]; then
        log_error "Could not resolve a fixed release tag from ${DEFAULT_DOWNLOAD_BASE}/latest"
        return 1
    fi
}

download_release_asset() {
    local name="$1" output="$2"
    curl --proto '=https' --proto-redir '=https' --fail --silent --show-error --location \
        --retry 3 --connect-timeout 15 --output "$output" \
        "${DEFAULT_DOWNLOAD_BASE}/download/${RELEASE_VERSION}/${name}"
}

stage_executable() {
    local program="$1" local_src="$2"
    local staged="$TMP_DIR/$program" asset="${program}-linux-${ARCH}" digest actual
    if [ -n "$local_src" ]; then
        log_step "Using local ${program}: ${local_src}"
        cp -- "$local_src" "$staged"
    else
        if [ ! -f "$TMP_DIR/SHA256SUMS" ]; then
            download_release_asset SHA256SUMS "$TMP_DIR/SHA256SUMS"
        fi
        # Read the one entry for this exact asset. Never let a manifest choose paths.
        digest=$(awk -v name="$asset" '$2 == name && NF == 2 { print $1 }' "$TMP_DIR/SHA256SUMS")
        if ! [[ "$digest" =~ ^[0-9a-f]{64}$ ]]; then
            log_error "Missing, duplicate or invalid SHA-256 for ${asset}"
            return 1
        fi
        log_step "Downloading ${asset} from release ${RELEASE_VERSION}"
        download_release_asset "$asset" "$staged"
        actual=$(sha256sum -- "$staged")
        if [ "${actual%% *}" != "$digest" ]; then
            log_error "SHA-256 mismatch for ${asset}"
            return 1
        fi
    fi
    chmod 755 "$staged"
}

stage_binaries() {
    if [ "$RELEASE_VERSION" = latest ] && { [ -z "$BINARY_SOURCE" ] || [ -z "$CLI_BINARY_SOURCE" ]; }; then
        pin_latest_release
    fi
    stage_executable xboard-node "$BINARY_SOURCE"
    stage_executable xbctl "$CLI_BINARY_SOURCE"
    # Only execute the downloaded pair after both files have been checked.
    "$TMP_DIR/xboard-node" -v >/dev/null
    "$TMP_DIR/xbctl" version >/dev/null
}

render_config() {
    local init_args=(
        config init
        --mode "$MODE"
        --panel-url "$PANEL_URL"
        --kernel "${KERNEL_TYPE:-singbox}"
        --health-port "${HEALTH_PORT:-0}"
        --token xboard_install_placeholder
        --version "$RELEASE_VERSION"
        --output "$TMP_DIR/config.yml"
        --credentials-out "$TMP_DIR/credentials.env"
        --meta "$TMP_DIR/install-meta.json"
        --install-root "$INSTALL_ROOT"
    )
    if [ -f "$CONFIG_FILE" ]; then
        init_args+=(--config "$CONFIG_FILE")
    fi
    if [ -f "$CREDENTIALS_FILE" ]; then
        init_args+=(--credentials-in "$CREDENTIALS_FILE")
    fi
    if [ "$MODE" = "machine" ]; then
        init_args+=(--machine-id "$MACHINE_ID")
    else
        init_args+=(--node-id "$NODE_ID")
        if [ -n "$NODE_TYPE" ]; then
            init_args+=(--node-type "$NODE_TYPE")
        fi
    fi
    if [ -n "$RUNTIME_GOMEMLIMIT" ]; then
        init_args+=(--gomemlimit "$RUNTIME_GOMEMLIMIT")
    fi
    if [ -n "$RUNTIME_GOGC" ] && [ "$RUNTIME_GOGC" -gt 0 ] 2>/dev/null; then
        init_args+=(--gogc "$RUNTIME_GOGC")
    fi

    local output
    output=$("$TMP_DIR/xbctl" "${init_args[@]}") || {
        log_error "xbctl config init failed"
        exit 1
    }

    # Keep the live credential out of xbctl's process arguments.
    local key line matched=0
    key=$(printf '%s\n' "$output" | sed -n 's/^ENV_KEY=//p')
    if ! [[ "$key" =~ ^INSTANCE_[A-Z0-9_]+_(API_KEY|MACHINE_TOKEN)$ ]]; then
        log_error "xbctl returned an invalid credential name"
        return 1
    fi
    while IFS= read -r line; do
        if [ "$line" = "${key}=xboard_install_placeholder" ]; then
            printf '%s=%s\n' "$key" "$TOKEN"
            matched=$((matched + 1))
        else
            printf '%s\n' "$line"
        fi
    done < "$TMP_DIR/credentials.env" > "$TMP_DIR/credentials.ready"
    if [ "$matched" -ne 1 ]; then log_error "Could not set the generated credential"; return 1; fi
    chmod 600 "$TMP_DIR/credentials.ready"
    mv -- "$TMP_DIR/credentials.ready" "$TMP_DIR/credentials.env"
    unset TOKEN
}

render_service() {
    cat >"$TMP_DIR/${SERVICE_NAME}" <<EOF_UNIT
[Unit]
Description=Xboard Node Backend
Documentation=https://github.com/LzamQ77/Xboard-Node-Releases
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=${INSTALL_ROOT}
EnvironmentFile=-${CREDENTIALS_FILE}
ExecStart=${BINARY_PATH} -c ${CONFIG_FILE}
Restart=always
RestartSec=5
TimeoutStopSec=180
LimitNOFILE=1048576
NoNewPrivileges=true
StandardOutput=journal
StandardError=journal

[Install]
WantedBy=multi-user.target
EOF_UNIT
}

backup_existing_state() {
    BACKUP_PATH=$(mktemp -d "${BACKUP_DIR}/$(date -u +%Y%m%dT%H%M%SZ).XXXXXXXX")
    if [ -x "$BINARY_PATH" ]; then
        cp "$BINARY_PATH" "$BACKUP_PATH/xboard-node"
    fi
    if [ -x "$CLI_PATH" ]; then
        cp "$CLI_PATH" "$BACKUP_PATH/xbctl"
    fi
    if [ -f "$CONFIG_FILE" ]; then
        cp "$CONFIG_FILE" "$BACKUP_PATH/config.yml"
    fi
    if [ -f "$CREDENTIALS_FILE" ]; then
        cp "$CREDENTIALS_FILE" "$BACKUP_PATH/credentials.env"
    fi
    if [ -f "$INSTALL_META" ]; then
        cp "$INSTALL_META" "$BACKUP_PATH/install-meta.json"
    fi
    if [ -f "$SERVICE_PATH" ]; then
        cp "$SERVICE_PATH" "$BACKUP_PATH/${SERVICE_NAME}"
        SERVICE_EXISTED=1
    else
        SERVICE_EXISTED=0
    fi
}

stop_existing_service() {
    if [ -f "$SERVICE_PATH" ] || systemctl is-active "$SERVICE_NAME" >/dev/null 2>&1; then
        systemctl stop "$SERVICE_NAME" || return 1
        if [ "$(systemctl show --property=Result --value "$SERVICE_NAME")" != success ]; then
            log_error "The existing service did not stop normally"
            return 1
        fi
    fi
}

install_staged_files() {
    stop_existing_service
    install -m 755 "$TMP_DIR/xboard-node" "$BINARY_PATH"
    install -m 600 "$TMP_DIR/config.yml" "$CONFIG_FILE"
    install -m 600 "$TMP_DIR/credentials.env" "$CREDENTIALS_FILE"
    install -m 644 "$TMP_DIR/install-meta.json" "$INSTALL_META"
    if [ -f "$0" ] && [ "$(realpath "$0")" != "$(realpath "$INSTALLER_COPY_PATH" 2>/dev/null || echo "$INSTALLER_COPY_PATH")" ]; then
        install -m 755 "$0" "$INSTALLER_COPY_PATH"
    fi
    install -m 755 "$TMP_DIR/xbctl" "$CLI_PATH"
    ln -sf "$CLI_PATH" /usr/bin/xbctl 2>/dev/null || true
    install -m 644 "$TMP_DIR/${SERVICE_NAME}" "$SERVICE_PATH"
    systemctl daemon-reload
    systemctl enable "$SERVICE_NAME" > /dev/null 2>&1
}

wait_for_health() {
    if ! systemctl is-active "$SERVICE_NAME" >/dev/null 2>&1; then
        return 1
    fi
    if [ "$HEALTH_ENABLED" -eq 0 ]; then
        return 0
    fi
    local attempt=0
    local max_attempts=30
    while [ "$attempt" -lt "$max_attempts" ]; do
        if ! systemctl is-active "$SERVICE_NAME" >/dev/null 2>&1; then
            return 1
        fi
        if curl -fsS "http://127.0.0.1:${HEALTH_PORT}/healthz" >/dev/null 2>&1; then
            return 0
        fi
        sleep 1
        attempt=$((attempt + 1))
    done
    return 1
}

show_recent_logs() {
    if command -v journalctl >/dev/null 2>&1; then
        journalctl -u "$SERVICE_NAME" -n 30 --no-pager || true
    fi
}

start_service() {
    if systemctl is-enabled "$SERVICE_NAME" >/dev/null 2>&1; then
        systemctl restart "$SERVICE_NAME"
    else
        systemctl start "$SERVICE_NAME"
    fi
    if ! wait_for_health; then
        log_error "Service failed health check"
        show_recent_logs
        return 1
    fi
}

perform_install() {
    detect_current_state
    require_reconfigure_confirmation
    TMP_DIR=$(mktemp -d)
    stage_binaries
    render_config
    render_service
    ensure_dirs
    backup_existing_state
    ROLLBACK_ARMED=1
    install_staged_files
    start_service

    log_info "Installation succeeded"
    log_info "Service: ${SERVICE_NAME}"
    log_info "Config: ${CONFIG_FILE}"
    log_info "Credentials: ${CREDENTIALS_FILE}"
    if [ "$HEALTH_ENABLED" -eq 1 ]; then
        log_info "Health: http://127.0.0.1:${HEALTH_PORT}/healthz"
    fi
    log_info "CLI: ${CLI_PATH}  (run '${CLI_PATH} list' if xbctl is not in PATH)"
}

# Publish a pair of staged executables using same-filesystem renames.
replace_programs() {
    local source=$1
    install -m 755 "$source/xboard-node" "$BINARY_STAGE/xboard-node" || return 1
    install -m 755 "$source/xbctl" "$BINARY_STAGE/xbctl" || return 1
    mv -fT -- "$BINARY_STAGE/xboard-node" "$BINARY_PATH" || return 1
    mv -fT -- "$BINARY_STAGE/xbctl" "$CLI_PATH"
}

perform_upgrade() {
    detect_current_state
    if [ "$CURRENT_STATE" != installed ] || [ ! -x "$CLI_PATH" ]; then
        log_error "Upgrade requires an existing Node installation with its service, configuration and xbctl"
        return 1
    fi
    load_health_port_from_config "$CONFIG_FILE"
    TMP_DIR=$(mktemp -d)
    stage_binaries
    mkdir -p "$BACKUP_DIR"
    BACKUP_PATH=$(mktemp -d "${BACKUP_DIR}/$(date -u +%Y%m%dT%H%M%SZ).XXXXXXXX")
    cp -- "$BINARY_PATH" "$BACKUP_PATH/xboard-node"
    cp -- "$CLI_PATH" "$BACKUP_PATH/xbctl"
    BINARY_STAGE=$(mktemp -d "${BINARY_PATH%/*}/.xboard-upgrade.XXXXXXXX")
    if ! stop_existing_service; then
        if ! systemctl is-active --quiet "$SERVICE_NAME"; then systemctl start "$SERVICE_NAME"; fi
        return 1
    fi
    ROLLBACK_ARMED=1
    replace_programs "$TMP_DIR"
    systemctl start "$SERVICE_NAME"
    if ! wait_for_health; then
        log_error "Upgrade health check failed"
        show_recent_logs
        return 1
    fi
    log_info "Upgrade succeeded. Previous programs: $BACKUP_PATH"
}

confirm_uninstall() {
    if [ "$YES" -eq 1 ]; then
        return
    fi
    echo
    read -r -p "Proceed with uninstall? [y/N]: " answer
    if ! [[ "$answer" =~ ^[Yy]$ ]]; then
        log_warn "Uninstall cancelled"
        exit 0
    fi
}

perform_uninstall() {
    confirm_uninstall
    if [ -f "$SERVICE_PATH" ]; then
        systemctl stop "$SERVICE_NAME" >/dev/null 2>&1 || true
        systemctl disable "$SERVICE_NAME" >/dev/null 2>&1 || true
        rm -f "$SERVICE_PATH"
        systemctl daemon-reload || true
    fi
    rm -f "$BINARY_PATH"
    rm -f "$CLI_PATH"
    rm -f /usr/bin/xbctl 2>/dev/null || true
    if [ "$PURGE" -eq 1 ]; then
        rm -rf "$INSTALL_ROOT"
        log_info "Removed ${INSTALL_ROOT}"
    else
        rm -f "$INSTALL_META"
        log_info "Config preserved under ${INSTALL_ROOT}"
    fi
    log_info "Uninstall complete"
}

perform_status() {
    detect_current_state
    echo
    echo -e "${BOLD}xboard-node install status${NC}"
    echo "  state:   ${CURRENT_STATE}"
    if [ -f "$INSTALL_META" ]; then
        echo "  meta:    ${INSTALL_META}"
        if [ -x "$CLI_PATH" ]; then
            "$CLI_PATH" list 2>/dev/null || true
        else
            # Simple key extraction from JSON (no Python needed)
            local val
            for key in config_mode version latest_instance_id instance_count updated_at; do
                val=$(sed -n "s/.*\"${key}\": *\"\{0,1\}\([^\"]*\)\"\{0,1\}.*/\1/p" "$INSTALL_META" | head -1)
                val="${val%,}"  # strip trailing comma from numeric JSON values
                [ -n "$val" ] && echo "  ${key}: ${val}"
            done
        fi
    fi
    if [ -f "$SERVICE_PATH" ]; then
        echo "  service: ${SERVICE_NAME}"
        systemctl status "$SERVICE_NAME" --no-pager || true
    fi
}

main() {
    parse_args "$@"
    case "$ACTION" in
        help)
            usage
            exit 0
            ;;
        status)
            ensure_systemd
            perform_status
            exit 0
            ;;
    esac

    check_root
    detect_arch
    detect_os
    ensure_systemd
    if [ "$ACTION" = install ] || [ "$ACTION" = upgrade ]; then
        if [ "$ACTION" = install ]; then
            validate_install_request
            detect_current_state
            require_reconfigure_confirmation
        fi
        install_dependencies
        exec 9>/run/xboard-machine-provision.lock
        if ! flock -n 9; then
            log_error "Another Node installer is active on this machine"
            exit 1
        fi
    fi

    case "$ACTION" in
        install)
            perform_install
            ;;
        upgrade)
            perform_upgrade
            ;;
        uninstall)
            perform_uninstall
            ;;
        *)
            log_error "Unknown action: $ACTION"
            usage
            exit 1
            ;;
    esac
}

main "$@"
