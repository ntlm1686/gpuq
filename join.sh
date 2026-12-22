#!/usr/bin/env bash
# Run as the joining account. Copy only program files, never credentials or state.
set -euo pipefail
umask 077
source_dir=$(cd "$(dirname "$(readlink -f "$0")")" && pwd)
dest="$HOME/gpuq"
case "${1:-}" in
  --update|--no-start|'') ;;
  *) echo 'Usage: bash join.sh [--no-start|--update]' >&2; exit 2;;
esac
user=$(id -un)
/usr/bin/python3 -I -c 'import json,sys
if sys.argv[1] not in json.load(open(sys.argv[2]))["owners"]:
    sys.exit("This account is not configured in GPUQ. Contact the coordinator.")' "$user" "$source_dir/config.json"
if [[ "${1:-}" == --update ]]; then
    [[ -d "$dest" && -O "$dest" && ! -L "$dest" && -f "$dest/config.json" ]] || {
        echo 'No local GPUQ installation. Run join.sh first.' >&2; exit 1;
    }
    if [[ -e "$dest/.git" ]]; then
        echo 'Git installation. Update with git pull --ff-only in your own clone.' >&2
        exit 1
    fi
    /usr/bin/python3 -I - "$source_dir" "$dest" <<'PY_UPDATE'
import os, shutil, sys, tempfile
from pathlib import Path
src, dst = map(Path, sys.argv[1:])
files = ['gpuq/core.py','gpuq/app.js','gpuq/index.html','skills/gpuq/SKILL.md']
for name in files:
    target = dst/name
    if not target.is_file() or target.resolve()!=target.absolute() or target.stat().st_uid!=os.getuid():
        sys.exit('Unexpected local file: '+name)
changed = [n for n in files if (src/n).read_bytes() != (dst/n).read_bytes()]
if changed:
    backup=Path(tempfile.mkdtemp(prefix='.backup-',dir=dst))
    for name in changed:
        (backup/name).parent.mkdir(parents=True,exist_ok=True)
        shutil.copy2(dst/name,backup/name)
    for name in changed:
        with tempfile.NamedTemporaryFile(dir=(dst/name).parent,delete=False) as f:
            f.write((src/name).read_bytes())
        os.replace(f.name,dst/name)
    print('Previous files saved in',backup)
else:
    print('Already up to date.')
PY_UPDATE
    "$dest/install.sh"
    exit 0
fi
if [[ -e "$dest" || -L "$dest" ]]; then
    if [[ ! -f "$dest/install.sh" || ! -O "$dest" || -L "$dest" ]]; then
        echo "Existing directory left untouched: $dest" >&2; exit 1
    fi
    echo "Using your existing copy in $dest"
else
    tmp=$(mktemp -d "$HOME/.gpuq-XXXXXXXX")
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
