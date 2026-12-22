# GPUQ

A cooperative GPU queue for people and coding agents sharing a Linux machine. Each user has priority on their own GPUs. Idle cards can be lent to other members after an idle window.

GPUQ combines a local CLI, a private browser dashboard, and an optional Codex skill. The scheduler coordinates allocations over a Unix socket. Each worker runs commands under its own Linux account. The dashboard currently uses Chinese labels.

## Quick start

Requirements include Linux, Python 3.12, NVIDIA drivers with `nvidia-smi`, Bash, tmux and curl. Optional direct HTTPS access requires OpenSSL. The runtime uses the Python standard library.

Each participant should work from a trusted copy of the code. On the coordinator account:

```bash
git clone https://github.com/ntlm1686/gpuq.git ~/gpuq
cd ~/gpuq
cp config.example.json config.json
```

Edit **config.json** before starting. The example uses fictional accounts. Replace them in `owners`, `ports` and `coordinator`. Assign disjoint physical GPU indices from `nvidia-smi`. Use a unique socket name in a shared, sticky directory and choose a local writable state directory with enough space for logs. Leave `https_host` empty for local-only access.

```bash
./install.sh
export PATH="$HOME/.local/bin:$PATH"
./start.sh
gpuq check
```

The installer links the CLI under `~/.local/bin` and the skill under the current Codex skills directory. You can also use `./gpuqctl` directly. Start a fresh Codex session to discover `$gpuq`.

For another account on the same machine, clone the same release, copy the agreed local configuration through a private channel and run the same install and start commands. Alternatively, after reviewing the source, the joining account can run `bash /path/to/configured/gpuq/join.sh`. This copies program files and the local configuration into its own directory without copying credentials, history or jobs. Existing copies are not automatically updated. Only the coordinator starts the scheduler.

## Submit work

```bash
gpuq check
gpuq submit --name sanity --gpus 1 --estimate 5m -- bash -c 'echo "$GPUQ_GPU_IDS"'
gpuq queue
gpuq job JOB_UUID
gpuq logs JOB_UUID
gpuq wait JOB_UUID --timeout 300
gpuq history
```

Submit one independent run per job. You can enqueue several seeds at once. Each job gets a fresh allocation and releases it when finished. Use `--after JOB_UUID` only for a real dependency. A failed predecessor skips dependent jobs. A wait timeout returns exit code 124 and leaves the job running.

Use foreground commands and absolute executable paths. The worker supplies the environment and the CLI records the submission directory. The dashboard runs commands with Bash. GPUQ sets `CUDA_VISIBLE_DEVICES` to device UUIDs, `GPUQ_GPU_IDS` to physical indices, `GPUQ_NGPUS` to the assigned count, and `GPUQ_JOB_ID` to the job ID. Do not override device visibility.

## Sharing and fairness

Update both workers to protocol 3. Each loan uses an entire owner group in one job. With two GPUs per owner, single-GPU jobs stay local, three-GPU jobs take one owned GPU and a borrowed pair, and four-GPU jobs need all four. The dashboard uses the scheduler's availability. Only unconfirmed grants expire (grant_seconds, default 60). If supervisor state is uncertain, check the process tree, GPU activity and local records. Only after a human verifies all processes have exited may the submitter use `gpuq reconcile UUID` to mark the job failed. Confirmed jobs have no runtime limit.

Each owner can set `gpuq share --lend auto --idle 30m --long 6h` or edit minutes on the dashboard. Auto lending tracks time since the owner last used either card. A confirmed loan or a known non-owner process outside the queue blocks allocation while busy but does not reset that clock. Unknown compute accounts, telemetry loss and coordinator restarts require a fresh observation window. Owner demand wins the next allocation. Use `--lend on` for immediate whole-group lending or `--lend off` to opt out. Borrowing defaults off. Enable it with `gpuq share --borrow on`. Both workers must be online and updated. Owned jobs use local cards, borrow jobs prefer them and spare jobs run last.

A single job estimated above the lender's threshold requires approval before borrowing. Check `gpuq inbox`, coordinate with `gpuq send USER "text" --job UUID` and approve with `gpuq approve UUID`. The dashboard shows approval requests. Only the CLI inbox displays recent messages. Poll `gpuq messages --after ID --wait 60` with the last message ID for up to 100 more. Messages are stored by the coordinator and require an active reader.

```bash
gpuq submit --name elastic --mode borrow --min-gpus 2 --gpus 4 --estimate 2h -- \
  bash -c 'exec torchrun --standalone --nproc-per-node="$GPUQ_NGPUS" train.py'
```

Elastic jobs choose the device count at launch. Ordinary distributed training cannot shrink in place. The dashboard compares estimates with actual process runtime. Estimates, owner requests (`gpuq recall UUID`), reservations and policy changes never interrupt work. Only cancel a running job on explicit human request. The submitter confirms `gpuq cancel UUID` interactively before the supervisor sends SIGTERM and, if needed, SIGKILL.

Owner-sized requests take priority. Short tasks can backfill known gaps. Eligible elastic and fixed requests for the whole machine alternate. A cancelled grant that never launched does not count as a turn. Long jobs requiring a loan can request consent while waiting. Approval never reserves GPUs or overrides a lending block. Wait for legacy jobs to finish before upgrading. Fixed requests for the entire machine may wait under sustained owner demand. Reserve your cards against lending with `gpuq reserve --gpus 0,1 --start YYYY-MM-DDTHH:MM --time 2h` using your own indices and an ISO date. Reservations do not stop your own jobs or external processes.

## Dashboard and security

Use `gpuq url` for a private local link. For remote access, forward your configured port over SSH, for example `ssh -N -L 9101:127.0.0.1:9101 alice@your-host`. Anyone holding your link can run commands as you. Do not share it.

Optional direct HTTPS is disabled by default. To opt in, set `https_host` to the machine's fully qualified hostname and run `gpuq host` in a separate terminal. It binds the host IPv4 address on your configured port plus ten. Restrict access to a trusted network. Use `gpuq login` from a trusted terminal, verify the self-signed certificate fingerprint before entering the one-time code, and sign out when done. Codes last five minutes and sessions last eight hours. Use a new configuration directory for a different host.

The scheduler checks Linux peer credentials. Job names and allocation information are shared. Commands, logs, login tokens and the coordinator database are stored under per-user private directories in `state_dir`. Keep secrets out of job names and logs. Logs can grow over time. Local temporary storage may be cleared by the host.

This is cooperative scheduling. GPUQ detects external usage and rechecks before launch, but it cannot prevent another process from bypassing the queue. Worker outages may delay recalls. A crashed supervisor may require manual verification before releasing stale allocations. For hard isolation, use an administrator-managed scheduler.

## Tests

```bash
python3 -B -m unittest discover -s tests -v
node --check gpuq/app.js
```

Unit tests simulate scheduling without GPU hardware. Node.js is only used for the optional JavaScript syntax check. The bundled Noto Sans SC font is distributed under the SIL Open Font License in [gpuq/FONT-LICENSE](gpuq/FONT-LICENSE).


### Queue maintenance

The dashboard pages through history in groups of 100. Use `gpuq history` for all entries and `gpuq job UUID` for a single record. Known local failures before launch yield their place for 120 seconds. If sharing settings cannot be read, lending and borrowing are suspended while running jobs remain supervised. Borrowing turns apply only when both sides are eligible, including the idle window in auto mode.

Failed database writes roll back the affected in-memory job and pause grants until the next successful write probe. Existing settings must include both lend and borrow. A storage warning appears below 1 GiB or 100 free inodes on the queue filesystem. Personal quotas may differ. If completion cannot be recorded locally or reported directly, verify the job manually before releasing its allocation.


## Updating this release

The scheduling change runs on the coordinator. Existing protocol 3 workers can stay online. In a Git clone use `git pull --ff-only`. For a copy installed by join.sh, review the configured source and run `bash /path/to/configured/gpuq/join.sh --update` from your own account. This updates the scheduler module, dashboard and skill, backing up previous files without replacing config.json or restarting workers. Refresh the page and use a new agent session to load the skill. Only the coordinator operator reloads the scheduler when the queue is quiet.
