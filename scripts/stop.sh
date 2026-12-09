#!/usr/bin/env bash
set -euo pipefail

release_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
if [[ "$(basename -- "$(dirname -- "$release_dir")")" != releases ]]; then
    printf 'Use this script from an installed release.\n' >&2
    exit 2
fi
install_dir=$(cd -- "$release_dir/../.." && pwd -P)
umask 077

pid_file="$install_dir/run/server.pid"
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

if [[ ! -f "$pid_file" ]] || ! read -r pid token < "$pid_file" || ! is_instance "$pid" "$token"; then
    rm -f -- "$pid_file"
    printf 'LightMcpServer is already stopped.\n'
    exit 0
fi

if ! kill -TERM "$pid" 2>/dev/null && is_instance "$pid" "$token"; then
    printf 'Could not stop LightMcpServer (PID %s).\n' "$pid" >&2
    exit 1
fi
for ((attempt = 0; attempt < 175; attempt++)); do
    if ! is_instance "$pid" "$token"; then
        rm -f -- "$pid_file"
        printf 'LightMcpServer stopped (PID %s).\n' "$pid"
        exit 0
    fi
    sleep 0.2
done
printf 'Timed out waiting for LightMcpServer to stop (PID %s).\n' "$pid" >&2
exit 1
