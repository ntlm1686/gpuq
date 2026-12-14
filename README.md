# GPUQ

A cooperative GPU queue for people and coding agents sharing a Linux machine. Each user has priority on their own GPUs. Idle cards can be lent to interruptible jobs when both people opt in.

GPUQ combines a local CLI, a private browser dashboard, and an optional Codex skill. The scheduler coordinates allocations over a Unix socket. Each worker runs commands under its own Linux account. The dashboard currently uses Chinese labels.

## Quick start

Requirements include Linux, Python 3.12, NVIDIA drivers with `nvidia-smi`, Bash, tmux and curl. Optional direct HTTPS access requires OpenSSL. The runtime uses the Python standard library.

Each participant should work from a trusted copy of the code. On the coordinator account:

```bash
git clone https://github.com/ntlm1686/gpuq.git ~/Code/gpuq
cd ~/Code/gpuq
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
gpuq submit --name sanity --gpus 1 --time 5m -- bash -c 'echo "$GPUQ_GPU_IDS"'
gpuq queue
gpuq job JOB_UUID
gpuq logs JOB_UUID
gpuq wait JOB_UUID --timeout 300
gpuq history
```

Submit one independent run per job. You can enqueue several seeds at once. Each job gets a fresh allocation and releases it when finished. Use `--after JOB_UUID` only for a real dependency. A failed predecessor skips dependent jobs. A wait timeout returns exit code 124 and leaves the job running.

Use foreground commands and absolute executable paths. The worker supplies the environment and the CLI records the submission directory. The dashboard runs commands with Bash. GPUQ sets `CUDA_VISIBLE_DEVICES` to device UUIDs, `GPUQ_GPU_IDS` to physical indices, `GPUQ_NGPUS` to the assigned count, and `GPUQ_JOB_ID` to the job ID. Do not override device visibility.

## Sharing and fairness

Lending and borrowing are both off by default. The owner runs `gpuq share --lend on` and the borrower runs `gpuq share --borrow on`. Both workers must be online for a new loan. Use `gpuq inbox` for current reservations and return requests.

| Mode | Placement | Owner recall |
|---|---|---|
| owned (default) | Only your own cards | Protected from loan recalls |
| borrow | Own cards first, then authorized idle cards | Configurable grace period |
| spare | Lowest priority | Immediate recall of borrowed GPUs |

```bash
gpuq submit --name elastic --mode borrow --min-gpus 2 --gpus 4 --time 2h -- \
  bash -c 'exec torchrun --standalone --nproc-per-node="$GPUQ_NGPUS" train.py'
```

Elastic jobs choose the device count at launch. Ordinary distributed training cannot shrink in place. **Timeout, cancellation or recall can terminate the entire process group.** GPUQ sends SIGTERM and then SIGKILL after the configured termination window. It does not save checkpoints or resume work. Use `gpuq cancel JOB_UUID` for your job and `gpuq recall JOB_UUID` for a loan on your cards.

Owner-sized requests take priority. Short tasks can backfill known gaps. Equally ranked borrowers alternate when both can run. Fixed requests for the entire machine may wait under sustained owner demand. Reserve your cards against lending with `gpuq reserve --gpus 0,1 --start YYYY-MM-DDTHH:MM --time 2h` using your own indices and an ISO date. Reservations do not stop your own jobs or external processes.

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
