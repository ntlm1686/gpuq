#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$(readlink -f "$0")")" && pwd)
bin="${HOME}/.local/bin"
skills="${CODEX_HOME:-$HOME/.codex}/skills"
dest="$skills/gpuq"
mkdir -p "$bin" "$skills"
if [[ -e "$bin/gpuq" || -L "$bin/gpuq" ]]; then
    if [[ ! "$bin/gpuq" -ef "$root/gpuqctl" ]]; then
        echo "Already installed from another source: $bin/gpuq" >&2
        exit 1
    fi
else
    ln -sT "$root/gpuqctl" "$bin/gpuq"
fi
if [[ -e "$dest" || -L "$dest" ]]; then
    if [[ ! "$dest" -ef "$root/skills/gpuq" ]]; then
        echo "Existing skill left untouched: $dest" >&2
        exit 1
    fi
else
    ln -sT "$root/skills/gpuq" "$dest"
fi
printf 'CLI: %s\nSkill: %s\n' "$bin/gpuq" "$dest"
if ! command -v gpuq >/dev/null; then echo 'Add ~/.local/bin to PATH or use ~/.local/bin/gpuq'; fi
