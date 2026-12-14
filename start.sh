#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$(readlink -f "$0")")"
if [[ ! -f config.json ]]; then
    echo 'Copy config.example.json to config.json and set local users first.' >&2
    exit 1
fi
user=$(id -un)
read -r coordinator port < <(/usr/bin/python3 -I -c 'import json,sys; c=json.load(open("config.json"));print(c["coordinator"],c["ports"][sys.argv[1]])' "$user")
start() {
    if ! tmux has-session -t "=$1" 2>/dev/null; then
        tmux new-session -d -s "$1" -c "$PWD" "./gpuqctl $2"
    fi
}
if [[ "$user" == "$coordinator" ]]; then start gpuq-coordinator server; fi
start "gpuq-$user" worker
for attempt in {1..12}; do
    if curl --noproxy '*' --silent --fail "http://127.0.0.1:$port/" >/dev/null 2>&1 &&
       ./gpuqctl status 2>/dev/null | /usr/bin/python3 -I -c 'import json,sys;d=json.load(sys.stdin);sys.exit(not d["workers"][d["user"]]["online"])' 2>/dev/null; then
        echo "GPUQ online for $user. Private URL: $PWD/gpuqctl url"
        exit 0
    fi
    sleep 1
done
echo "Check ./gpuqctl status and tmux ls on the coordinator host" >&2
exit 1
