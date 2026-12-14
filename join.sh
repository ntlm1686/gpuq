#!/usr/bin/env bash
# Run as the joining account. Copy only program files, never credentials or state.
set -euo pipefail
umask 077
source_dir=$(cd "$(dirname "$(readlink -f "$0")")" && pwd)
dest="$HOME/Code/gpuq"
case "${1:-}" in
  --no-start|'') ;;
  *) echo 'Usage: bash join.sh [--no-start]' >&2; exit 2;;
esac
user=$(id -un)
/usr/bin/python3 -I -c 'import json,sys
if sys.argv[1] not in json.load(open(sys.argv[2]))["owners"]:
    sys.exit("This account is not configured in GPUQ. Contact the coordinator.")' "$user" "$source_dir/config.json"
if [[ -e "$dest" || -L "$dest" ]]; then
    if [[ ! -f "$dest/install.sh" || ! -O "$dest" || -L "$dest" ]]; then
        echo "Existing directory left untouched: $dest" >&2; exit 1
    fi
    echo "Using your existing copy in $dest"
else
    mkdir -p "$HOME/Code"
    tmp=$(mktemp -d "$HOME/Code/.gpuq-XXXXXXXX")
    (
        cd "$source_dir"
        mkdir -p "$tmp/gpuq" "$tmp/skills/gpuq/agents" "$tmp/bin"
        cp README.md AGENTS.md config.example.json config.json gpuqctl install.sh start.sh "$tmp/"
        cp gpuq/{*.py,app.js,index.html,FONT-LICENSE,noto-sc.woff2} "$tmp/gpuq/"
        cp skills/gpuq/SKILL.md "$tmp/skills/gpuq/"
        cp skills/gpuq/agents/openai.yaml "$tmp/skills/gpuq/agents/"
        ln -s ../gpuqctl "$tmp/bin/gpuq"
        chmod 700 "$tmp/"{gpuqctl,install.sh,start.sh}
    )
    mv -Tn "$tmp" "$dest"
    [[ ! -d "$tmp" ]] || { echo 'Concurrent installation detected' >&2; exit 1; }
fi
"$dest/install.sh"
if [[ "${1:-}" != --no-start ]]; then
    "$dest/start.sh"
    "$HOME/.local/bin/gpuq" check
fi
