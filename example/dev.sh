#!/bin/sh
# `wash dev` for the example, on a machine whose own `wash` was built without
# the `host-component-plugins` feature: builds both components with your
# `wash`, then runs them in the image that has it. Linux, for host networking.
set -eu
cd "$(dirname "$0")"

(cd .. && wash build)
wash build

# Under the project: Docker installed as a snap cannot see /tmp.
run=target/dev
mkdir -p "$run/.wash"
cp ../target/wasm32-wasip2/release/mysql_component_plugin.wasm "$run/plugin.wasm"
cp target/wasm32-wasip2/release/mysql_notes.wasm "$run/app.wasm"
# The same config, pointed at the built files, with nothing left to build.
sed -e 's|command: cargo .*|command: "true"|' \
    -e 's|component_path: .*|component_path: app.wasm|' \
    -e 's|file: \.\./.*|file: ./plugin.wasm|' \
    .wash/config.yaml >"$run/.wash/config.yaml"

exec docker run --rm --init --name wasmcloud-mysql-dev --network host \
  -v "$PWD/$run":/work -w /work \
  ghcr.io/wasmcloud/wash:2.11.0-all-features dev --non-interactive
