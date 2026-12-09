#!/usr/bin/env bash
set -euo pipefail

release_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
if [[ "$(basename -- "$(dirname -- "$release_dir")")" != releases || ! -f "$release_dir/light-mcp-server.jar" ]]; then
    printf 'Use this script from an installed release.\n' >&2
    exit 2
fi
install_dir=$(cd -- "$release_dir/../.." && pwd -P)
cd -- "$install_dir"
umask 077

pid_file="$install_dir/run/server.pid"
log_file="$install_dir/logs/server.log"
exec 9>"$install_dir/run/instance.lock"
flock -x 9

is_instance() {
    local pid="$1" token="$2"
    local executable instance option jar_path
    [[ "$pid" =~ ^[1-9][0-9]*$ && "$pid" != 1 && "$token" =~ ^[[:xdigit:]-]{36}$ ]] || return 1
    {
        IFS= read -r -d '' executable &&
        IFS= read -r -d '' instance &&
        IFS= read -r -d '' option &&
        IFS= read -r -d '' jar_path
    } 2>/dev/null < "/proc/$pid/cmdline" &&
        [[ "${executable##*/}" == java && "$instance" == "-Dlightmcp.instance.id=$token" &&
            "$option" == -jar && "$jar_path" == "$install_dir"/releases/release-*/light-mcp-server.jar ]]
}

if [[ -f "$pid_file" ]] && read -r pid token < "$pid_file" && is_instance "$pid" "$token"; then
    printf 'LightMcpServer is already running (PID %s).\n' "$pid"
    exit 0
fi
rm -f -- "$pid_file"

if [[ -f "$install_dir/config/server.env" ]]; then
    set -a
    source "$install_dir/config/server.env"
    set +a
fi
export MCP_ROUTES_FILE="${MCP_ROUTES_FILE:-$install_dir/config/routes.properties}"
java_bin=java
if [[ -n "${JAVA_HOME:-}" ]]; then
    java_bin="$JAVA_HOME/bin/java"
fi
if ! command -v -- "$java_bin" > /dev/null; then
    printf 'Java executable not found: %s\n' "$java_bin" >&2
    exit 1
fi

touch -- "$log_file"
log_offset=$(wc -c < "$log_file")
read -r token < /proc/sys/kernel/random/uuid
nohup "$java_bin" "-Dlightmcp.instance.id=$token" -jar "$release_dir/light-mcp-server.jar" \
    < /dev/null >> "$log_file" 2>&1 9>&- &
pid=$!
printf '%s %s\n' "$pid" "$token" > "$pid_file"

for ((attempt = 0; attempt < 150; attempt++)); do
    if ! kill -0 "$pid" 2>/dev/null; then
        rm -f -- "$pid_file"
        printf 'LightMcpServer exited during startup. See %s\n' "$log_file" >&2
        exit 1
    fi
    if tail -c "+$((log_offset + 1))" -- "$log_file" | grep -F 'LightMcpServer listening on ' > /dev/null; then
        printf 'LightMcpServer started (PID %s). Log: %s\n' "$pid" "$log_file"
        exit 0
    fi
    sleep 0.2
done
if is_instance "$pid" "$token"; then
    kill -TERM "$pid" 2>/dev/null || true
fi
printf 'LightMcpServer did not finish startup in 30 seconds. See %s\n' "$log_file" >&2
exit 1
