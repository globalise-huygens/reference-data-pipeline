#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

target="${1:-build-all}"
log_file="${2:-${target}-$(date +%Y%m%d-%H%M%S).log}"

make "$target" 2>&1 | tee "$log_file"
