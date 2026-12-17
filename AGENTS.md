# jobq: guide for agents

This machine is shared by several people and several AI agents (typically one per project).
**Any job that runs longer than a few minutes, uses more than ~2 GB of RAM, more than 2 threads, or the GPU must go
through this queue.** Never start such a job directly in a shell or with `&`/`nohup`.

The command is `jobq`. Its queue directory (called `$JOBQ_DIR` below) is the folder of `readlink -f $(which jobq)`.
A daemon (systemd unit `jobq.service`) starts jobs when there
is room for them. You don't need to start or babysit it.

**Your job runs under your own account**, the account that ran `jobq add`, so it can read and write exactly what you
can. Its record and its log are readable by you only. Everyone sees the list (`QUEUE.md`, `jobq status`): name,
project, account, size, state and result, but no commands, folders, environment or logs.

## Submit

```bash
jobq add --name <short_name> --threads <T> --mem <peak GB> --time <30m|6h|2d> [--gpu <MB>] [--high] -- <command ...>
```

- `--name`: letters, digits, `_ . + -`. Make it unique within your project (e.g. `train_shd_s1`).
- `--threads`: how many cores the job really uses. The job gets `OMP_NUM_THREADS`, `MKL_NUM_THREADS` and
  `OPENBLAS_NUM_THREADS` set to it, plus `JOBQ_THREADS`; pass that value to tools that take their own thread option
  (`NUM_CORES`, `-j`, `torch.set_num_threads`, ...). The queue counts cores by use, not by declaration: a running
  job reserves its declared threads for its first 5 min, afterwards the cores it actually uses (5 min average), so
  over-declaring costs others nothing for long. Under CPU contention jobs share the cores in proportion to their
  declared threads (cgroup `cpu.weight`), so the declaration is also the job's CPU priority.
- `--mem`: your best estimate of peak RAM in GB. Nobody can predict it exactly, so the queue protects itself:
  - A job starts when its declaration + 3 GB fits in free RAM. It reserves its declaration for its first 5 min
    (and 5 min after a resume), afterwards only the RAM it actually uses, so an over-declared job stops blocking
    others after 5 min, and a job that grows late may find the RAM taken (then the memory guard pauses it, below).
  - Any job may use up to 50 GB of RAM (whatever it declared); beyond that it pages to swap.
  - If free RAM still drops below 5 GB, the memory guard steps in (below). Your job may be paused, never OOM-killed.
  For a GPU job, `--mem` is the host (CPU) RAM only; GPU memory goes in `--gpu`.
- `--time`: expected run time (`45m`, `6h`, `2d`; a plain number means hours). Optional, but always give it: it lets
  your job start earlier (see Waiting). Base it on a previous or smaller run (`done/*.json` has start and end) and
  round up. The job is never stopped for running longer.
- `--gpu`: GPU memory in MB. GPU jobs start at least 3 min apart and only if the GPU has that much free.
- Waiting: smaller jobs may start ahead of a bigger one when they fit (backfill). A frozen or HIGH job, or a job that has
  waited 30 min for RAM or threads, gets a **reserved start**: the time enough running jobs are expected to have
  ended (from their `--time`) for both its RAM and its threads. Later jobs may then start ahead of it only if their
  `--time` ends before that reserved start, or is at most max(2 h, 20 % of the waiting job's `--time`), or if it would
  still fit (RAM and threads) with them running. So short jobs never wait long behind a big one, and a big job is
  delayed by them by at most 20 % of its own run time. A job without `--time` can't start this way.
  Running jobs without `--time` count as never ending.
- `--high`: high priority. It starts before every normal job, and normal jobs don't start while a high one waits.
  Use it only when the user asked for it.
- `--stall-min N` (default 60): the job is killed if it holds more than 1 GB of RAM and uses no CPU for N minutes.
  Use `0` for jobs that legitimately sleep while holding memory.
- `--cwd DIR` (default: current dir). The job starts in this folder, entered under your account. The project tag is
  the first folder of the working directory below the projects root set at install (override with `--project`).
- Your current environment variables (PATH, conda/venv, nix, ...) are captured at submit time and used for the job,
  except names containing KEY/TOKEN/SECRET/PASSW/CREDENTIAL. The job file in `pending/` is readable by you only.
- Shell syntax works if you pass one string: `jobq add --name x --mem 4 -- 'cd sub && make -j4 > out.txt'`.

Jobs run at `nice 19`, idle I/O priority and the lowest CPU weight, so other users never notice them. On machines
installed with `--exclusive-swap`, only queue jobs may use swap. Jobs inherit the daemon's CPU affinity (QUEUE.md
shows it when it is not every CPU, e.g. a faulty core fenced off): don't widen it with `taskset`/`numactl` unless the
user asks.

## Check

```bash
jobq status            # daemon state, running / pending (with the reason it waits) / last 10 finished jobs
jobq status --json     # same, machine-readable (fields: running, pending[].waiting_for, done[].rc, idle_hogs)
jobq log <name>        # tail of the job's log (stdout+stderr), -n 200 for more
jobq wait <name>       # blocks until the job ends; exit 0 if rc 0, else 1. In Claude Code run it with
                       # run_in_background so you are notified when it finishes instead of polling.
jobq cancel <name>     # removes your pending job, or stops your running one (whole process tree) within 5 s
```

`<name>` matches across your projects. Add `--project <folder>` if another of your projects uses the same name.
You can only cancel your own jobs; for someone else's, ask the admin (`sudo jobq cancel <name>`).
A live overview is in `$JOBQ_DIR/QUEUE.md`. The daemon rewrites it every 30 s, so read it, don't edit it.
Finished jobs keep their record in `done/` (rc, start/end, peak RAM, peak swap, kill reason) and their log in `logs/`
(your own jobs' only). A job file the daemon could not accept ends in `done/` with `rc` "rejected: <reason>".

## Watchdog (automatic)

- Memory guard, every 5 s: if free RAM falls below 5 GB, a running CPU job is **frozen** (it stops where it is) and
  its memory pushed to swap: the job that grew fastest in the last 5 min if it holds more than 20 GB, else the job
  that is furthest over its `--mem` (RAM + swap, by more than 20 GB), otherwise the newest one (HIGH jobs last, GPU jobs never). A frozen job then heads the waiting list with its known size (RAM + swap
  when frozen, or its declaration if larger): it resumes by itself when that fits with free RAM still 8 GB above
  zero (5 GB freeze line + 3 GB margin), gets a reserved start like any waiting big job, and after
  resuming that full size stays reserved for it. A job too big for the machine resumes alone (the part above the
  50 GB cap stays in swap). `status` shows it as `FROZEN`. A frozen job loses no work, only time.

- Processes left behind by a finished job are killed (they would otherwise hold RAM).
- A running job that holds > 1 GB and used no CPU for `--stall-min` minutes is killed. `status` marks it `STALLED`
  after 10 min.
- Processes outside the queue (any user) that hold > 2 GB and have been idle 30 min are listed as `IDLE-HOG` in
  `status`. They are reported only, never killed. Tell the user about them.

## Rules for agents

1. Estimate `--mem`, `--threads` and `--time` honestly. Measure on a small run first if unsure (`done/*.json` records
   `peak_ram_gb`).
2. Don't touch other projects' jobs, and don't `cancel` anything you didn't submit unless the user says so.
3. Never submit jobs as root (`sudo jobq add` is refused). Pausing the queue (`sudo touch $JOBQ_DIR/PAUSE`, running
   jobs continue) is for the admin only.
4. If `jobq status` says `daemon DOWN`, tell the user. Don't start jobs outside the queue.
5. Short, light commands (compiling a small file, a quick test under 2 GB / 2 threads / a few minutes) don't need the
   queue.

## Admin

See README.md: install, security rules, daemon log (`$JOBQ_DIR/daemon.log`, `systemctl status jobq`), tuning constants
at the top of `jobq.py`. A code update is installed with `sudo bash <checkout>/systemd/install.sh` (the daemon reloads
the new code without stopping jobs).
