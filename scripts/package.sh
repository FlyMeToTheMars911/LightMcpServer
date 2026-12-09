#!/usr/bin/env bash
set -euo pipefail

repo_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
cd -- "$repo_dir"

mvn -B -DskipTests package

mkdir -p -- dist
dist_dir=$(cd -- dist && pwd -P)
build_dir=$(mktemp -d dist/.build-XXXXXXXX)
cleanup() {
    local build_path
    build_path=$(cd -- "$build_dir" && pwd -P) || return
    if [[ "$build_path" == "$dist_dir"/.build-* ]]; then
        rm -rf -- "$build_path"
    fi
}
trap cleanup EXIT

release_dir="$build_dir/release"
mkdir -p -- "$release_dir/scripts" "$release_dir/config"

cp -- target/light-mcp-server.jar "$release_dir/"
cp -- scripts/deploy.sh scripts/start.sh scripts/stop.sh "$release_dir/scripts/"
chmod 755 -- "$release_dir/scripts/"*.sh
cp -- config/routes.properties.example "$release_dir/config/"
(
    cd -- "$release_dir"
    tar -czf ../light-mcp-server.tar.gz -- light-mcp-server.jar scripts/deploy.sh \
        scripts/start.sh scripts/stop.sh config/routes.properties.example
)
mv -f -- "$build_dir/light-mcp-server.tar.gz" "$dist_dir/light-mcp-server.tar.gz"
printf 'Package ready: %s\n' "$dist_dir/light-mcp-server.tar.gz"
