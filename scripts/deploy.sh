#!/usr/bin/env bash
set -euo pipefail

if [[ "$#" -ne 2 ]]; then
    printf 'Usage: %s <release.tar.gz> <install-directory>\n' "$0" >&2
    exit 2
fi

archive=$(realpath -e -- "$1")
umask 077
mkdir -p -- "$2"
install_dir=$(cd -- "$2" && pwd -P)
mkdir -p -- "$install_dir/releases" "$install_dir/config" "$install_dir/run" "$install_dir/logs"

exec 8>"$install_dir/run/deploy.lock"
flock -x 8

if [[ -e "$install_dir/current" && ! -L "$install_dir/current" ]]; then
    printf 'Expected current to be a symbolic link: %s\n' "$install_dir/current" >&2
    exit 1
fi

releases_dir=$(cd -- "$install_dir/releases" && pwd -P)
if [[ "$releases_dir" != "$install_dir/releases" ]]; then
    printf 'Expected releases to be a directory inside %s\n' "$install_dir" >&2
    exit 1
fi
release_dir=$(mktemp -d "$releases_dir/release-XXXXXXXX")
release_link="releases/${release_dir##*/}"
next_link="$install_dir/.current-${release_dir##*/}"
cleanup() {
    rm -f -- "$next_link"
    if [[ "$(readlink -- "$install_dir/current" 2>/dev/null || true)" != "$release_link" ]]; then
        if [[ "$release_dir" == "$releases_dir"/release-* ]]; then
            rm -rf -- "$release_dir"
        fi
    fi
}
trap cleanup EXIT

mkdir -p -- "$release_dir/scripts" "$release_dir/config"
for member in light-mcp-server.jar scripts/deploy.sh scripts/start.sh scripts/stop.sh config/routes.properties.example; do
    tar -xOzf "$archive" -- "$member" > "$release_dir/$member"
    if [[ ! -s "$release_dir/$member" ]]; then
        printf 'Empty package member: %s\n' "$member" >&2
        exit 1
    fi
done
chmod 700 -- "$release_dir/scripts/"*.sh

routes_file="$install_dir/config/routes.properties"
if [[ ! -e "$routes_file" && ! -L "$routes_file" ]]; then
    cp --no-clobber -- "$release_dir/config/routes.properties.example" "$routes_file"
fi

ln -s -- "$release_link" "$next_link"
mv -Tf -- "$next_link" "$install_dir/current"
printf 'Deployed to: %s\n' "$install_dir/current"
