#!/usr/bin/env python3
"""jobq: a memory-aware job queue for a shared Linux machine used by several people and AI agents.

The daemon runs as root (systemd: jobq.service) and starts every job under the account that submitted it. The program
and the queue state live in one root-owned folder (or $JOBQ_DIR); AGENTS.md is the guide for the agents that submit jobs.

Every job declares the threads it uses, the peak memory it may need and (optionally) the GPU memory. The daemon starts a
pending job only when
  * the cores reserved by the running jobs plus the job's threads stay within the budget (default 1.5 x the CPUs the
    daemon may use; jobs inherit its CPU affinity). A running job reserves its declared threads for its first 5 min
    (and 5 min after a resume), afterwards the cores it actually uses (5 min average); its cgroup's cpu.weight is its
    declared threads, so under contention jobs share the cores in proportion to their declarations,
  * MemAvailable minus the not-yet-used part of the running jobs' memory leaves the job's memory plus a margin (3 GB),
  * (GPU jobs) the GPU has that much free memory,
  * no high-priority job is waiting (high-priority jobs go first; normal jobs backfill only when none is blocked).
Jobs run under `nice -n 19 ionice -c3` in jobq.slice (CPU weight 1: other users' work always wins). Each job gets its
own cgroup with a 50 GB RAM cap (beyond it, swap). Admission counts RAM by use: a new job needs its declaration (+ margin)
free and reserves it for its first 5 min (and 5 min after a resume), afterwards only what it uses. Memory guard (every 5 s):
free RAM < 5 GB -> the fastest-growing job above 20 GB (else the job > 20 GB over its declaration, else the newest
CPU job) is frozen and pushed to swap. GPU jobs
are never frozen. A frozen job is then a waiting job at the head of the queue whose size is known (RAM + swap when
frozen, at least its declaration); it resumes when that fits above the freeze line + margin, and after resuming that
size stays reserved for it. A job too big for the machine resumes alone (the part above its cap stays in swap).
Backfill with time estimates (--time): when a frozen, high-priority or long-waiting job is blocked by memory, it gets a reserved
start time (when enough running jobs are expected to have ended); a later job may start ahead of it only if its own
estimate ends before that time, or is at most max(2 h, 20 % of the blocked job's estimate), or if it fits in RAM and
threads that stay spare at that time. Running jobs without an estimate
count as never ending; an overrunning job is expected to end now (it is never stopped for overrunning).
Optionally (install.sh --exclusive-swap) jobq.slice is the only slice allowed to swap.

Watchdog: leftover processes of a finished job are killed; a running job that holds > 1 GB RAM and used no CPU for
--stall-min minutes (default 60, 0 = never) is killed; idle processes outside the queue that hold > 2 GB are reported.

Security: the submitter of a job is the owner of its file in pending/, never a field inside it. The daemon accepts only
a regular file with one link that nobody else can write, from an account with uid 1000-59999, keeps only the known
fields, and in the job's process drops to the owner's groups, gid and uid before anything of the job is used (its
folder, command and environment). Job records and logs are readable by the job's owner only; QUEUE.md and state.json
list every job without its command, folder, environment or log.

  jobq add --name NAME --threads T --mem GB [--time 6h] [--gpu MB] [--high] [--cwd DIR] -- command ...
  jobq status [--json] [--all]       jobq wait NAME       jobq log NAME       jobq cancel NAME
  jobq daemon                        (run by systemd: jobq.service)
  jobq takeover --from OLD_DIR       (run by install.sh: hand the running jobs of an older jobq to this daemon)
  sudo touch $JOBQ_DIR/PAUSE      (no new job starts until removed; running jobs continue)
  sudo touch $JOBQ_DIR/RELOAD     (the daemon re-executes itself with the current code; jobs keep running)
"""
from __future__ import annotations

import argparse
import errno
import grp
import json
import os
import pwd
import re
import shlex
import signal
import stat
import subprocess
import sys
import time
from pathlib import Path


def read_conf(f: Path) -> dict:
    try:
        c = json.loads(f.read_text())
        return c if isinstance(c, dict) else {}
    except (OSError, ValueError):
        return {}


HERE = Path(__file__).resolve().parent
CONF = read_conf(HERE / "jobq.conf")     # install.sh writes {"projects_root": ...}; a source checkout may add {"dir": ...}
Q = Path(os.environ.get("JOBQ_DIR") or CONF.get("dir") or HERE)
# job project tag = first folder below this root in the job's working dir
PROJECTS = Path(os.environ.get("JOBQ_PROJECTS_ROOT") or CONF.get("projects_root") or Q.parent)
PENDING, RUNNING, DONE, LOGS = Q / "pending", Q / "running", Q / "done", Q / "logs"
BIG_GB = 50.0          # RAM cap of a single job (whatever it declared); beyond it the job pages to swap
CPUS = sorted(os.sched_getaffinity(0))   # CPUs jobs may use: the daemon's affinity, inherited by every job
THREAD_BUDGET = int(1.5 * len(CPUS))   # declared threads of running jobs (jobs often declare more than they use)
MARGIN_GB = 3.0        # RAM always left free for the OS and the other users
STALL_RAM_GB = 1.0     # a stalled job is killed only if it holds at least this much RAM
FREEZE_BELOW_GB = 5.0  # free RAM below this: freeze the newest CPU job and push it to swap
GROWER_GB = 20.0       # freeze first: the fastest grower holding more than this, else a job this far over its declaration
STARVE_MIN = 30       # a job waiting this long for RAM/threads stops later jobs from starting ahead of it
RAMP_MIN = 5          # a job reserves its declared threads and RAM this long after a start or resume, then what it uses
SHORT_H = 2.0         # jobs up to max(this, SHORT_SHARE x the waiting big job's --time) may always start ahead of it
SHORT_SHARE = 0.2
HOG_RAM_GB, HOG_IDLE_MIN = 2.0, 30   # report idle processes outside the queue above this RAM
GUARD_S = 5            # memory guard and cancel requests every GUARD_S seconds, a full daemon pass every 6 of them
SECRET = re.compile(r"KEY|TOKEN|SECRET|PASSW|CREDENTIAL", re.I)
UID_MIN, UID_MAX = 1000, 60000       # accounts whose jobs are accepted: no root, no system accounts, no nobody
STEM = r"\d{1,20}_[A-Za-z0-9_.+-]{1,100}"     # job id = file name in pending/: <time_ns>_<name>
NAME_RE = re.compile(r"[A-Za-z0-9_.+-]{1,100}")
MAX_FILE = 1 << 20     # largest accepted job file (bytes)
# runs as the job's owner: enters the job's folder, runs the command at the lowest priority, records its exit code
WRAPPER = ('cd -- "$1" || { echo "jobq: cannot enter the job folder $1" >&2; echo 126 >| "$3"; exit 126; }\n'
           '/usr/bin/nice -n 19 /usr/bin/ionice -c3 /bin/bash -c "$2"\n'
           'echo $? >| "$3"\n')


def ts(t: str) -> float:
    return time.mktime(time.strptime(t, "%Y-%m-%d %H:%M:%S"))


def hours(x: str) -> float:
    """'30m', '6h', '2d' or a plain number of hours."""
    m = re.fullmatch(r"(\d+(?:\.\d+)?)([mhd]?)", x.strip())
    if not m:
        raise argparse.ArgumentTypeError("expected e.g. 30m, 6h or 2d")
    return float(m[1]) * {"m": 1 / 60, "h": 1, "d": 24, "": 1}[m[2]]


def dur(h) -> str:
    return "-" if not h else f"{h * 60:.0f}m" if h < 1 else f"{h:.3g}h" if h < 48 else f"{h / 24:.3g}d"


def end_ts(j: dict) -> float:
    """Expected end of a running job: inf without an estimate; an overrunning job is expected to end now."""
    if not j.get("time_h"):
        return float("inf")
    return max(ts(j["started"]) + 3600 * j["time_h"], time.time())


def now() -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S")


def mem_available_gb() -> float:
    for line in open("/proc/meminfo"):
        if line.startswith("MemAvailable:"):
            return int(line.split()[1]) / 1024 / 1024
    return 0.0


def gpu_free_mb() -> float:
    try:
        out = subprocess.run(["nvidia-smi", "--query-gpu=memory.free", "--format=csv,noheader,nounits"],
                             capture_output=True, text=True, timeout=20).stdout
        return float(out.split()[0])
    except Exception:
        return 0.0


def alive(pid) -> bool:
    try:
        try:
            os.kill(int(pid), 0)
        except PermissionError:     # another user's process, e.g. the daemon seen from another user's `jobq status`
            pass
        return open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()[0] != "Z"   # a zombie counts as finished
    except PermissionError:         # /proc hides other users' processes (hidepid): it exists
        return True
    except (OSError, ValueError, TypeError):
        return False


def cpu_ranges(cpus: list[int]) -> str:
    """[1, 2, 3, 5] -> '1-3,5'"""
    out, i = [], 0
    while i < len(cpus):
        k = i
        while k + 1 < len(cpus) and cpus[k + 1] == cpus[k] + 1:
            k += 1
        out.append(f"{cpus[i]}-{cpus[k]}" if k > i else str(cpus[i]))
        i = k + 1
    return ",".join(out)


def system_usage() -> dict:
    """Whole machine, all users: busy cores (0.5 s sample), RAM, swap and GPU memory in use."""
    def ticks():
        f = [int(x) for x in open("/proc/stat").readline().split()[1:]]
        return sum(f), f[3] + f[4]          # total, idle + iowait
    t0, i0 = ticks(); time.sleep(0.5); t1, i1 = ticks()
    m = {l.split(":")[0]: int(l.split()[1]) / 1024 ** 2 for l in open("/proc/meminfo")}
    try:
        g = subprocess.run(["nvidia-smi", "--query-gpu=memory.used,memory.total", "--format=csv,noheader,nounits"],
                           capture_output=True, text=True, timeout=20).stdout.split(",")
        gpu = (float(g[0]) / 1024, float(g[1]) / 1024)
    except Exception:
        gpu = (0.0, 0.0)
    return {"cores_busy": round(os.cpu_count() * (1 - (i1 - i0) / max(1, t1 - t0)), 1), "cores": len(CPUS),
            "ram_used_gb": round(m["MemTotal"] - m["MemAvailable"], 1), "ram_total_gb": round(m["MemTotal"]),
            "swap_used_gb": round(m["SwapTotal"] - m["SwapFree"], 1), "swap_total_gb": round(m["SwapTotal"]),
            "gpu_used_gb": round(gpu[0], 1), "gpu_total_gb": round(gpu[1])}


def tree_pids(pid: int) -> list[int]:
    out = subprocess.run(["ps", "-e", "-o", "pid=,ppid="], capture_output=True, text=True).stdout
    children = {}
    for line in out.split("\n"):
        f = line.split()
        if len(f) == 2:
            children.setdefault(int(f[1]), []).append(int(f[0]))
    res, stack = [], [pid]
    while stack:
        p = stack.pop()
        res.append(p)
        stack.extend(children.get(p, []))
    return res


def proc_rss_cpu(pid: int) -> tuple[float, float]:
    """(resident GB, CPU seconds) of one process."""
    try:
        f = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
        return int(f[21]) * os.sysconf("SC_PAGE_SIZE") / 1024 ** 3, (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")
    except (OSError, IndexError, ValueError):
        return 0.0, 0.0


def job_usage(stem: str, j: dict) -> tuple[float, float, float]:
    """(RAM GB without page cache, swap GB, CPU seconds) of a running job: from its cgroup, else from its process tree."""
    cg = job_cg(stem)
    if cg is not None and cg.is_dir():
        try:
            st = dict(l.split() for l in open(f"{cg}/memory.stat"))
            cpu = dict(l.split() for l in open(f"{cg}/cpu.stat"))
            swap = int(open(f"{cg}/memory.swap.current").read())
            return int(st["anon"]) / 1024 ** 3, swap / 1024 ** 3, int(cpu["usage_usec"]) / 1e6
        except (OSError, KeyError, ValueError):
            pass
    ram = cpu = 0.0
    for p in tree_pids(j["pid"]) if j.get("pid") else []:
        r, c = proc_rss_cpu(p)
        ram, cpu = ram + r, cpu + c
    return ram, 0.0, cpu


def ram_limit(j: dict) -> float:
    return j["ram"] if j.get("ram") else BIG_GB


def known_size(j: dict) -> float:
    """RAM a job that has been frozen will take: what it has shown (RAM + swap when frozen) or its declaration,
    whichever is larger (it may not have reached its peak yet), up to its cap."""
    return min(max(j.get("shown_gb", 0), j["mem"]), ram_limit(j))


def charge(j: dict) -> float:
    """RAM the job can actually occupy (a job declaring more than its cap holds the cap and swaps the rest)."""
    return min(j["mem"], ram_limit(j))


def load(f: Path):
    """A JSON file the caller trusts (records in running/ and done/ are written by root only), or None."""
    try:
        return json.loads(f.read_text())
    except (OSError, ValueError):
        return None


def drop_acl(fd: int):
    """Remove the ACL a new file got from its folder's default ACL, so its mode alone decides who may read it."""
    try:
        os.removexattr(fd, "system.posix_acl_access")
    except OSError:
        pass


def write_file(f: Path, data: str, mode: int = 0o644, gid: int | None = None):
    """Write atomically (temporary file + rename) with exactly this mode: a default ACL of the folder can't widen it."""
    tmp = f.with_name(f".{f.name}.{os.getpid()}.{time.time_ns()}.tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
    try:
        b = data.encode()
        while b:
            b = b[os.write(fd, b):]
        drop_acl(fd)
        if gid is not None:
            os.fchown(fd, -1, gid)
        os.fchmod(fd, mode)
        os.close(fd)
        os.replace(tmp, f)
    except BaseException:
        try:
            os.close(fd)
        except OSError:
            pass
        tmp.unlink(missing_ok=True)
        raise


def save(f: Path, j: dict):
    """A public file (state.json): readable by everyone."""
    write_file(f, json.dumps(j, indent=1))


def private_gid(uid) -> int | None:
    """The gid of an account's own group (same name, nobody else in it), or None."""
    try:
        pw = pwd.getpwuid(int(uid))
        gr = grp.getgrgid(pw.pw_gid)
    except (KeyError, TypeError, ValueError, OverflowError):
        return None
    if gr.gr_name != pw.pw_name or not set(gr.gr_mem) <= {pw.pw_name}:
        return None
    if any(p.pw_gid == gr.gr_gid and p.pw_uid != pw.pw_uid for p in pwd.getpwall()):
        return None
    return gr.gr_gid


def save_record(f: Path, j: dict):
    """A job record (running/, done/): written by root, readable by the job's owner (through the owner's private group)
    and by nobody else."""
    gid = private_gid(j.get("uid")) if os.geteuid() == 0 else None
    write_file(f, json.dumps(j, indent=1), 0o640 if gid is not None else 0o600, gid)


def jobs(d: Path) -> list[tuple[Path, dict]]:
    """Job records in running/ or done/ that the caller can read (all for root, one's own for a user)."""
    res = [(f, load(f)) for f in sorted(d.glob("*.json"))] if d.exists() else []
    return [(f, j) for f, j in res if isinstance(j, dict)]


def project_of(cwd: str) -> str:
    p = Path(cwd).resolve()
    parts = p.relative_to(PROJECTS).parts if p.is_relative_to(PROJECTS) else ()
    return parts[0] if parts else p.name


def user_name(uid) -> str:
    try:
        return pwd.getpwuid(int(uid)).pw_name
    except (KeyError, TypeError, ValueError, OverflowError):
        return str(uid)


# ---- job files from users: checked before anything else is done with them

class Reject(Exception):
    pass


def read_job_file(f: Path, max_bytes: int = MAX_FILE, others_may_write: bool = False) -> tuple[os.stat_result, bytes]:
    """Read a file a user put in pending/ without trusting it: no symlink (O_NOFOLLOW), no FIFO or device (opened
    non-blocking, must be a regular file), one link only (a hard link would lend another account's ownership), not
    writable by anyone but its owner (else someone else chose its content). Its owner (st_uid) is the submitter."""
    try:
        fd = os.open(f, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_NOCTTY | os.O_CLOEXEC)
    except OSError as e:
        raise Reject("a symlink" if e.errno == errno.ELOOP else f"cannot open it ({e.strerror})")
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise Reject("not a regular file")
        if st.st_nlink != 1:
            raise Reject("a hard link")
        if st.st_mode & 0o022 and not others_may_write:
            raise Reject("other accounts can write it (create it with mode 0600)")
        if st.st_size > max_bytes:
            raise Reject("too large")
        data = b""
        while len(data) <= max_bytes:
            b = os.read(fd, max_bytes + 1 - len(data))
            if not b:
                break
            data += b
        if len(data) > max_bytes:
            raise Reject("too large")
        return st, data
    finally:
        os.close(fd)


def num_field(raw: dict, k: str, default, lo, hi, integer: bool = False):
    v = raw.get(k)
    if v is None:
        v = default
    if isinstance(v, bool) or not isinstance(v, (int, float)) or v != v:
        raise Reject(f"{k}: not a number")
    if integer:
        if v != int(v):
            raise Reject(f"{k}: not a whole number")
        v = int(v)
    else:
        v = float(v)
    if not lo <= v <= hi:
        raise Reject(f"{k}: outside {lo}..{hi}")
    return v


def text_field(v, what: str, maxlen: int = 4096) -> str:
    if not isinstance(v, str) or "\0" in v or len(v) > maxlen:
        raise Reject(f"{what}: not a valid string")
    return v


def validate(raw) -> dict:
    """The fields of a submitted job, each checked; anything else in the file is ignored."""
    if not isinstance(raw, dict):
        raise Reject("not a JSON object")
    for k in ("name", "project"):
        if not isinstance(raw.get(k), str) or not NAME_RE.fullmatch(raw[k]):
            raise Reject(f"{k}: letters, digits, _ . + - only (at most 100)")
    cwd = text_field(raw.get("cwd"), "cwd")
    if not cwd.startswith("/"):
        raise Reject("cwd: not an absolute path")
    cmd = raw.get("cmd")
    if not isinstance(cmd, list) or not cmd or len(cmd) > 10000:
        raise Reject("cmd: not a list of strings")
    cmd = [text_field(c, "cmd", 1 << 18) for c in cmd]
    env = raw.get("env") or {}
    if not isinstance(env, dict) or len(env) > 4096:
        raise Reject("env: not an object")
    for k, v in env.items():
        if not k or "=" in k or "\0" in k or not isinstance(v, str) or "\0" in v:
            raise Reject("env: a variable has an invalid name or value")
    if not isinstance(raw.get("high", False), bool):
        raise Reject("high: not true or false")
    return {"name": raw["name"], "project": raw["project"],
            "threads": num_field(raw, "threads", 1, 1, 4096, integer=True),
            "mem": num_field(raw, "mem", 2.0, 0, 1e5), "gpu": num_field(raw, "gpu", 0.0, 0, 1e8),
            "high": raw.get("high", False), "time_h": num_field(raw, "time_h", 0.0, 0, 1e6),
            "ram": num_field(raw, "ram", 0.0, 0, 1e5), "stall_min": num_field(raw, "stall_min", 60, 0, 1e9, integer=True),
            "cwd": cwd, "cmd": cmd, "env": dict(env)}


def parse_pending(f: Path, stem: str) -> dict:
    """A pending job: its checked fields, its owner (uid, user) and when it was queued (the file's ctime, which its
    owner can't set back). Raises Reject."""
    st, data = read_job_file(f)
    uid = st.st_uid
    if not UID_MIN <= uid < UID_MAX:
        raise Reject(f"jobs of uid {uid} are not accepted")
    try:
        pw = pwd.getpwuid(uid)
    except KeyError:
        raise Reject(f"no account with uid {uid}")
    try:
        raw = json.loads(data)
    except ValueError:
        raise Reject("not valid JSON")
    j = validate(raw)
    return j | {"uid": uid, "user": pw.pw_name, "added": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(st.st_ctime))}


def pending_files(only_uid: int | None = None) -> list[tuple[Path, dict]]:
    """Valid pending jobs (of one account if only_uid is given), read safely and without side effects."""
    try:
        entries = sorted(os.scandir(PENDING), key=lambda e: e.name)
    except OSError:
        return []
    out = []
    for e in entries:
        m = re.fullmatch(rf"({STEM})\.json", e.name)
        if not m:
            continue
        try:
            if only_uid is not None and e.stat(follow_symlinks=False).st_uid != only_uid:
                continue
            out.append((Path(e.path), parse_pending(Path(e.path), m[1])))
        except (Reject, OSError):
            continue
    return out


# ---- per-job cgroups (the daemon runs in jobq.service, a delegated unit in jobq.slice): each job gets its own child
# cgroup with a RAM cap (memory.max) and swap allowed
CG_ROOT = None
IN_DAEMON = False      # the daemon finds its cgroup folder itself; only the CLI takes it from state.json


def cg_setup(log):
    """Move the daemon into <unit>/daemon and enable the memory controller for job cgroups. Only inside a delegated
    jobq service unit: a root daemon started from a login shell must not rearrange that session's cgroup."""
    global CG_ROOT
    try:
        rel = open("/proc/self/cgroup").read().strip().split("::", 1)[1]
        base = Path("/sys/fs/cgroup" + rel)
        if base.name == "daemon":
            base = base.parent
        delegated = False
        for attr in ("trusted.delegate", "user.delegate"):
            try:
                delegated = delegated or os.getxattr(base, attr) == b"1"
            except OSError:
                pass
        if not delegated and re.fullmatch(r"jobq[\w@.-]*\.service", base.name):    # ask systemd itself
            try:
                delegated = subprocess.run(["systemctl", "show", "-p", "Delegate", "--value", base.name],
                                           capture_output=True, text=True, timeout=20).stdout.strip() == "yes"
            except (OSError, subprocess.SubprocessError):
                pass
        if not (re.fullmatch(r"jobq[\w@.-]*\.service", base.name) and delegated
                and os.access(base / "cgroup.subtree_control", os.W_OK)):
            log.write(f"{now()} no per-job cgroups: {base} is not a delegated jobq service unit\n")
            return
        (base / "daemon").mkdir(exist_ok=True)
        # cgroup v2 "no internal processes": every process of the unit itself moves to daemon/
        for pid in (base / "cgroup.procs").read_text().split():
            try:
                (base / "daemon" / "cgroup.procs").write_text(pid)
            except OSError:
                pass
        (base / "cgroup.subtree_control").write_text("+memory +pids")
        try:
            (base / "cgroup.subtree_control").write_text("+cpu")
        except OSError as e:
            log.write(f"{now()} no cpu controller for job cgroups (no per-job cpu.weight): {e}\n")
        CG_ROOT = base
        log.write(f"{now()} per-job cgroups under {base}\n")
    except Exception as e:
        log.write(f"{now()} no per-job cgroups: {e}\n")


def cg_root_cli():
    """The CLI's view of the daemon's cgroup folder (from state.json, which only the daemon writes)."""
    global CG_ROOT
    if IN_DAEMON or CG_ROOT is not None:
        return
    r = str(state().get("cg_root") or "")
    if r.startswith("/sys/fs/cgroup/") and ".." not in r:
        CG_ROOT = Path(r)


def job_cg(stem: str):
    """A job's cgroup, always derived from its id, never from a path stored in a record."""
    return CG_ROOT / f"job-{stem}" if CG_ROOT is not None and re.fullmatch(STEM, stem) else None


def cg_job(stem: str, ram_gb: float, threads: int = 1):
    """Create a new job cgroup (an existing one, stale or not, is never reused) with its RAM cap and CPU weight."""
    if CG_ROOT is None:
        return None
    cg = CG_ROOT / f"job-{stem}"
    cg.mkdir()
    (cg / "memory.max").write_text(str(int(ram_gb * 1024 ** 3)))
    (cg / "memory.swap.max").write_text("max")
    cg_weight(cg, threads)
    return cg


def cg_weight(cg, threads: int):
    """CPU share under contention in proportion to the declared threads (1 thread = the default weight 100)."""
    try:
        (Path(cg) / "cpu.weight").write_text(str(max(1, min(10000, threads * 100))))
    except OSError:
        pass


def cg_kill(cg) -> int:
    """Kill every process left in a job cgroup; returns how many there were."""
    try:
        n = len(Path(cg, "cgroup.procs").read_text().split())
        if n:
            Path(cg, "cgroup.kill").write_text("1")
        return n
    except OSError:
        return 0


def kill_job(stem: str, j: dict):
    """Kill a job's whole process tree through its cgroup. Only a daemon without cgroups that is not root (a test
    setup) signals the recorded process group instead."""
    cg = job_cg(stem)
    if cg is not None:
        cg_kill(cg)
    elif os.geteuid() != 0 and j.get("pid"):
        try:
            os.killpg(j["pid"], signal.SIGTERM)
        except (OSError, TypeError):
            pass


def job_alive(stem: str, j: dict) -> bool:
    """A running job's main process still runs: alive, not a zombie, and (with cgroups) in the job's own cgroup, so a
    recycled pid elsewhere does not count."""
    pid = j.get("pid")
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 1:
        return False
    try:
        if open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()[0] == "Z":
            return False
        if CG_ROOT is None:
            return True
        return open(f"/proc/{pid}/cgroup").read().strip().endswith(f"/job-{stem}")
    except (OSError, IndexError):
        return False


def read_rc(stem: str, j: dict):
    """Exit code the job's wrapper wrote (the file belongs to the job's owner, who may write anything into it)."""
    path = j.get("rc_file") or str(LOGS / f"{stem}.rc")
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
        try:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                return None
            return int(os.read(fd, 64).decode().strip())
        finally:
            os.close(fd)
    except (OSError, ValueError, UnicodeDecodeError):
        return None


def create_owned(f: Path, uid: int, gid: int) -> int:
    """A new file in a root-owned folder, given to the job's account (mode 0600). Returns its open descriptor."""
    fd = os.open(f, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
    try:
        drop_acl(fd)
        if os.geteuid() == 0:
            os.fchown(fd, uid, gid)
        os.fchmod(fd, 0o600)
    except BaseException:
        os.close(fd)
        raise
    return fd


def job_env(j: dict, stem: str) -> dict:
    """The environment captured at submit time (never the daemon's own), plus the thread settings."""
    pw = pwd.getpwuid(j["uid"])
    env = dict(j.get("env") or {})
    env.setdefault("PATH", "/usr/local/bin:/usr/bin:/bin")
    env.setdefault("HOME", pw.pw_dir)
    env.setdefault("SHELL", pw.pw_shell)
    env["USER"] = env["LOGNAME"] = pw.pw_name
    for k in ("OMP_NUM_THREADS", "MKL_NUM_THREADS", "OPENBLAS_NUM_THREADS", "NUMEXPR_NUM_THREADS", "JOBQ_THREADS"):
        env[k] = str(j["threads"])
    env["TORCHINDUCTOR_COMPILE_THREADS"] = "1"
    env["JOBQ_ID"] = stem
    return env


def spawn(stem: str, j: dict, cg) -> subprocess.Popen:
    """Start a job under its owner's account. As root the daemon only creates the job's log and exit-code files (in its
    own folder) and, in the child, moves it into its cgroup and drops to the owner's groups, gid and uid. The job's
    folder, command and environment are used only after that."""
    pw = pwd.getpwuid(j["uid"])
    uid, gid = pw.pw_uid, pw.pw_gid
    root = os.geteuid() == 0
    if not root and uid != os.geteuid():
        raise PermissionError("a daemon that is not root runs only its own account's jobs")
    groups = os.getgrouplist(pw.pw_name, gid)
    env = job_env(j, stem)
    logf, rcf = LOGS / f"{stem}.log", LOGS / f"{stem}.rc"
    lfd = create_owned(logf, uid, gid)
    os.close(create_owned(rcf, uid, gid))
    procs_file = str(cg / "cgroup.procs") if cg is not None else None

    def enter():        # in the child between fork and exec (the daemon has no threads)
        if procs_file:
            fd = os.open(procs_file, os.O_WRONLY)
            try:
                os.write(fd, str(os.getpid()).encode())
            finally:
                os.close(fd)
        if root:
            os.setgroups(groups)
            os.setresgid(gid, gid, gid)
            os.setresuid(uid, uid, uid)
            if os.getresuid() != (uid, uid, uid) or os.getresgid() != (gid, gid, gid):
                raise PermissionError("could not switch to the job's account")

    inner = j["cmd"][0] if len(j["cmd"]) == 1 else shlex.join(j["cmd"])
    try:
        return subprocess.Popen(["/bin/bash", "-c", WRAPPER, "jobq", j["cwd"], inner, str(rcf)], cwd="/", env=env,
                                stdin=subprocess.DEVNULL, stdout=lfd, stderr=subprocess.STDOUT,
                                start_new_session=True, preexec_fn=enter)
    finally:
        os.close(lfd)


# ---- commands

def cmd_add(a):
    if not a.command:
        sys.exit("no command")
    if os.geteuid() == 0:
        sys.exit("jobs never run as root: submit them from your own account")
    if not NAME_RE.fullmatch(a.name):
        sys.exit("--name: letters, digits, _ . + - only (at most 100)")
    cwd = str(Path(a.cwd).resolve())
    project = re.sub(r"[^A-Za-z0-9_.+-]", "_", a.project or project_of(cwd))[:100] or "-"
    env = {k: v for k, v in os.environ.items() if not SECRET.search(k)}
    job = {"name": a.name, "project": project, "threads": a.threads, "mem": a.mem, "gpu": a.gpu,
           "high": a.high, "time_h": a.time, "ram": a.ram, "stall_min": a.stall_min, "cwd": cwd, "cmd": a.command, "env": env,
           "added": now()}
    try:
        validate(job)
    except Reject as e:
        sys.exit(f"invalid job: {e}")
    me = os.geteuid()
    for f, j in pending_files(me) + jobs(RUNNING):
        if j["name"] == a.name and j["project"] == project and j.get("uid") == me:
            print(f"warning: {project}/{a.name} is already {f.parent.name}", file=sys.stderr)
    f = PENDING / f"{time.time_ns()}_{a.name}.json"
    try:
        write_file(f, json.dumps(job, indent=1), 0o600)
    except PermissionError:
        sys.exit(f"cannot write to {PENDING}: you are not allowed to submit jobs to this queue")
    lim = ram_limit(job)
    note = f", RAM cap {lim:.0f} GB (rest to swap)" if job["mem"] > lim else ""
    print(f"queued {project}/{a.name}{' [HIGH]' if a.high else ''} ({f.stem}){note}")


def state() -> dict:
    s = load(Q / "state.json")
    return s if isinstance(s, dict) else {}


def pub_running(f: Path, j: dict, st: dict, ram: float, swap: float) -> dict:
    return {k: j.get(k) for k in ("name", "project", "user", "threads", "mem", "gpu", "high", "pid", "started", "log",
                                  "stalled_since", "frozen", "time_h", "early", "shown_gb")} | {
        "id": f.stem, "ram_gb": round(ram, 2), "cores": st.get("reserved", {}).get(f.stem), "swap_gb": round(swap, 2),
        "ram_cap_gb": ram_limit(j)}


def pub_pending(f: Path, j: dict, st: dict, swap: float | None = None) -> dict:
    return {k: j.get(k) for k in ("name", "project", "user", "threads", "mem", "gpu", "high", "added", "time_h",
                                  "frozen", "shown_gb")} | ({"swap_gb": round(swap, 2)} if swap is not None else {}) | {
        "id": f.stem, "waiting_for": st.get("waiting", {}).get(f.stem, "next daemon pass")}


def pub_done(f: Path, j: dict) -> dict:
    return {k: j.get(k) for k in ("name", "project", "user", "rc", "started", "ended", "log", "mem", "peak_ram_gb",
                                  "peak_swap_gb", "killed")} | {"id": f.stem}


def daemon_up(st: dict) -> bool:
    return alive(st.get("pid")) and time.time() - st.get("heartbeat", 0) < 120


def status_dict(n_done: int, st: dict | None = None, pending: list | None = None) -> dict:
    """The whole queue. Root (and the daemon) read every record; another account gets the daemon's public snapshot
    (at most 30 s old) plus its own jobs."""
    st = state() if st is None else st
    if os.geteuid() != 0 and pending is None:
        return status_snapshot(st, n_done)
    cg_root_cli()
    running = []
    for f, j in jobs(RUNNING):
        if j.get("frozen"):     # listed with the waiting jobs below
            continue
        ram, swap, _ = job_usage(f.stem, j)
        running.append(pub_running(f, j, st, ram, swap))
    # frozen jobs head the waiting list (oldest first): they wait to resume
    frozen = sorted([(f, j | {"added": j["frozen"]}) for f, j in jobs(RUNNING) if j.get("frozen")],
                    key=lambda fj: fj[1].get("started") or "")
    if pending is None:
        pending = pending_files()
    waiting = st.get("waiting", {})
    pend = [pub_pending(f, j, st, job_usage(f.stem, j)[1]) for f, j in frozen] + [
        pub_pending(f, j, st) for f, j in sorted(pending, key=lambda fj: (
            not fj[1].get("high"), "(waiting longer)" in waiting.get(fj[0].stem, ""), fj[1]["added"], fj[0].name))]
    done = [pub_done(f, j) for f, j in sorted(jobs(DONE), key=lambda fj: fj[1].get("ended") or "")[-n_done:][::-1]]
    return {"daemon": "up" if daemon_up(st) else "DOWN", "paused": (Q / "PAUSE").exists(), "cgroups": st.get("cgroups"),
            "threads_budget": st.get("budget"), "cpus": st.get("cpus"), "threads_used": round(sum(r["cores"] or r["threads"] for r in running), 1),
            "mem_available_gb": round(mem_available_gb(), 1), "gpu_free_mb": gpu_free_mb(), "system": system_usage(),
            "running": running, "pending": pend, "done": done, "idle_hogs": st.get("hogs", [])}


def status_snapshot(st: dict, n_done: int) -> dict:
    """status_dict for an account that may read only its own records: the daemon's last snapshot, live machine
    numbers, and the caller's own jobs the snapshot does not have yet."""
    s = dict(st.get("status") or {})
    for k in ("running", "pending", "done", "idle_hogs"):
        s[k] = list(s.get(k) or [])
    s |= {"daemon": "up" if daemon_up(st) else "DOWN", "paused": (Q / "PAUSE").exists(),
          "mem_available_gb": round(mem_available_gb(), 1), "gpu_free_mb": gpu_free_mb(), "system": system_usage()}
    for k, v in (("cgroups", st.get("cgroups")), ("threads_budget", st.get("budget")), ("cpus", st.get("cpus")),
                 ("threads_used", 0.0)):
        s.setdefault(k, v)
    known = {x.get("id") for x in s["pending"] + s["running"]}
    s["pending"] += [pub_pending(f, j, {}) for f, j in pending_files(os.geteuid()) if f.stem not in known]
    if n_done > len(s["done"]):
        mine = {f.stem: pub_done(f, j) for f, j in jobs(DONE)}
        merged = {d.get("id"): d for d in s["done"]} | mine
        s["done"] = sorted(merged.values(), key=lambda d: d.get("ended") or "", reverse=True)[:n_done]
    return s


def since(t: str | None) -> str:
    """Duration from a '%Y-%m-%d %H:%M:%S' time until now, as 3d 04:05 / 04:05."""
    if not t:
        return ""
    m = int(time.time() - time.mktime(time.strptime(t, "%Y-%m-%d %H:%M:%S"))) // 60
    return (f"{m // 1440}d " if m >= 1440 else "") + f"{m % 1440 // 60:02d}:{m % 60:02d}"


def span(a: str | None, b: str | None) -> str:
    if not a or not b:
        return ""
    m = int(time.mktime(time.strptime(b, "%Y-%m-%d %H:%M:%S")) - time.mktime(time.strptime(a, "%Y-%m-%d %H:%M:%S"))) // 60
    return (f"{m // 1440}d " if m >= 1440 else "") + f"{m % 1440 // 60:02d}:{m % 60:02d}"


def cg_text(j: dict) -> str:
    """Threads as C, GPU memory as G: '4C', '1C + G 3.0 GB'."""
    return f"{j['threads']}C" + (f" + G {j['gpu'] / 1024:.1f} GB" if j.get("gpu") else "")


def num(x) -> str:
    return "-" if x is None else f"{x:.1f}"


def gb(x) -> str:
    return "-" if x is None else f"{x:.1f} GB"


def owner_of_projects() -> str:
    try:
        return user_name(PROJECTS.stat().st_uid)
    except OSError:
        return ""


def label(r: dict, home: str) -> str:
    """project/name, plus the account when it is not the owner of the projects folder."""
    return f"{r['project']}/{r['name']}" + (f" ({r['user']})" if r.get("user") and r["user"] != home else "")


def result(d: dict) -> str:
    if d["rc"] == 0:
        return "ok"
    if isinstance(d["rc"], str) and d["rc"].startswith("rejected"):
        return d["rc"]
    return f"FAIL rc {d['rc']}" + (f" ({d['killed']})" if d.get("killed") else "")


def table(head: list[str], rows: list[list], right: str) -> list[str]:
    """Markdown table with padded columns, so it is aligned in the raw file too. right: 'r'/'l' per column."""
    rows = [[str(c) for c in r] for r in rows]
    w = [max(len(x) for x in col) for col in zip(head, *rows)]
    cell = lambda x, i: x.rjust(w[i]) if right[i] == "r" else x.ljust(w[i])
    line = lambda r: "| " + " | ".join(cell(x, i) for i, x in enumerate(r)) + " |"
    rule = "|" + "|".join("-" * (w[i] + 1) + ":" if right[i] == "r" else "-" * (w[i] + 2) for i in range(len(w))) + "|"
    return [line(head), rule] + [line(r) for r in rows]


def render_md(s: dict) -> str:
    """The queue as a Markdown page (QUEUE.md, rewritten by the daemon on every pass)."""
    home = owner_of_projects()
    L = ["# Job queue", "",
         f"Updated {now()} (every 30 s)  ",
         f"Daemon {s['daemon']}{', PAUSED (no new starts)' if s['paused'] else ''} | threads {s['threads_used']}/"
         f"{s['threads_budget']} | free RAM {s['mem_available_gb']} GB | free GPU {s['gpu_free_mb'] / 1024:.1f} GB"
         + (f" | jobs on CPUs {s['cpus']} of 0-{os.cpu_count() - 1}" if s.get("cpus") not in (None, f"0-{os.cpu_count() - 1}")
            else ""), ""]
    u = s["system"]
    if not u["swap_total_gb"]:
        L += ["**WARNING: the machine has no swap.** Frozen jobs stay in RAM, and a job above its RAM cap is killed "
              "instead of paging.", ""]
    L += [f"## Running ({len(s['running'])})", ""]
    rows = [["SYSTEM", "", f"{u['cores_busy']:.0f}/{u['cores']}C + G {u['gpu_used_gb']:.1f}/{u['gpu_total_gb']}",
             f"{s['threads_used']:.1f}", f"{sum(r['mem'] for r in s['running']):.1f}", f"{u['ram_used_gb']:.1f}/{u['ram_total_gb']}",
             f"{u['swap_used_gb']:.1f}/{u['swap_total_gb']}", ""]]
    for r in sorted(s["running"], key=lambda r: r["started"] or ""):
        flag = (" HIGH" if r.get("high") else "") + (" STALLED" if r.get("stalled_since") else "") + \
               (" (early)" if r.get("early") else "")
        rows.append([f"{label(r, home)}{flag}", since(r["started"]), cg_text(r),
                     num(r.get("cores")), f"{r['mem']:.1f}", f"{r['ram_gb']:.1f}", f"{r['swap_gb']:.1f}", dur(r.get("time_h"))])
    L += table(["Job", "For", "CPU/GPU", "Cores", "Decl GB", "RAM GB", "Swap GB", "Decl time"], rows, "lllrrrrr")
    L += ["", "Cores: what the job reserves of the thread budget: its declared threads for its first 5 min, then the cores "
          "it uses (RAM likewise: Decl GB for 5 min, then RAM GB). Decl time: the job's --time estimate (- = none). "
          "(early) = started ahead of a waiting job because it is short or ends before that job's reserved start. "
          "(name) = the account the job runs as, when it is not the owner of the projects folder."]
    L += ["", f"## Next up ({len(s['pending'])}, in start order)", ""]
    if s["pending"]:
        rows = [[i, label(p, home), "FROZEN" if p.get("frozen") else "HIGH" if p["high"] else "",
                 p["added"][5:16], cg_text(p),
                 f"{p['mem']:.1f}", dur(p.get("time_h")), p["waiting_for"]] for i, p in enumerate(s["pending"], 1)]
        L += table(["#", "Job", "Prio", "Queued", "CPU/GPU", "Decl GB", "Time", "Waiting for"], rows, "rllllrrl")
        L += ["", "FROZEN jobs (Queued = frozen at) resume first, when the RAM + swap they have shown fits. Smaller jobs "
              "further down may start first when they fit (backfill). Ahead of a FROZEN or HIGH job or a job that has "
              "waited more than 30 min, only jobs whose --time ends before its reserved start or is at most max(2 h, "
              "20 % of its --time), or that leave it enough RAM and cores, may start."]
    else:
        L.append("Queue empty.")
    L += ["", "## Recently finished", ""]
    if s["done"]:
        rows = []
        for d in s["done"]:
            rows.append([label(d, home), result(d), (d["ended"] or "")[5:16], span(d["started"], d["ended"]),
                         num(d.get("mem")), num(d.get("peak_ram_gb")), num(d.get("peak_swap_gb"))])
        L += table(["Job", "Result", "Ended", "Took", "Decl GB", "Peak RAM GB", "Peak swap GB"], rows, "llllrrr")
    else:
        L.append("None yet.")
    week = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(time.time() - 7 * 86400))
    per = {}
    for _, j in jobs(DONE):
        if (j.get("ended") or "") >= week and j.get("peak_ram_gb") is not None and j.get("mem"):
            n, dsum, psum, mx = per.get(j["project"], (0, 0.0, 0.0, 0.0))
            per[j["project"]] = (n + 1, dsum + j["mem"], psum + j["peak_ram_gb"], max(mx, j["peak_ram_gb"] / j["mem"]))
    if per:
        L += ["", "## Declared vs peak RAM per project (finished jobs, last 7 days)", ""]
        L += table(["Project", "Jobs", "Decl GB", "Peak GB", "Decl/peak", "Worst peak/decl"],
                   [[p, n, f"{d:.0f}", f"{pk:.0f}", f"{d / max(pk, 0.1):.1f}x", f"{mx:.0%}"]
                    for p, (n, d, pk, mx) in sorted(per.items())], "lrrrrr")
        L += ["", "Peak includes the job's file cache, so it slightly overstates real use."]
    if s["idle_hogs"]:
        L += ["", "## Idle processes outside the queue holding > 2 GB (reported, not killed)", ""]
        L += table(["PID", "User", "RAM GB", "Idle min", "Command"],
                   [[h["pid"], h["user"], h["rss_gb"], h["idle_min"], h["cmd"][:60].replace("|", "/")] for h in s["idle_hogs"]],
                   "rlrrl")
    return "\n".join(L) + "\n"


def cmd_status(a):
    s = status_dict(10 ** 6 if a.all else 10)
    if a.md:
        print(render_md(s), end="")
        return
    if a.json:
        print(json.dumps(s, indent=1))
        return
    home = owner_of_projects()
    print(f"daemon {s['daemon']}{' PAUSED' if s['paused'] else ''}, threads {s['threads_used']}/{s['threads_budget']}, "
          f"MemAvailable {s['mem_available_gb']} GB, GPU free {s['gpu_free_mb']:.0f} MB, "
          f"per-job cgroups {'yes' if s['cgroups'] else 'NO'}")
    for r in s["running"]:
        stall = f"  STALLED since {r['stalled_since']}" if r.get("stalled_since") else ""
        print(f"RUNNING  {label(r, home):45s} thr {r['threads']:2d} ({num(r.get('cores'))} used) "
              f"mem {r['mem']:5.1f} GB  "
              f"now {r['ram_gb']:5.1f} GB + swap {r['swap_gb']:5.1f} GB  since {r['started']}{stall}")
    for p in s["pending"]:
        print(f"{'FROZEN  ' if p.get('frozen') else 'PENDING*' if p['high'] else 'PENDING '} "
              f"{label(p, home):45s} thr {p['threads']:2d} mem {p['mem']:5.1f} GB  "
              + (f"swap {p['swap_gb']:5.1f} GB  since {p['frozen']}  " if p.get("frozen") else "")
              + f"waits for {p['waiting_for']}")
    for d in s["done"]:
        extra = f"  ({d['killed']})" if d.get("killed") else ""
        print(f"DONE     {label(d, home):45s} rc {d['rc']}  {d['started'] or '-'} -> {d['ended']}{extra}")
    for h in s["idle_hogs"]:
        print(f"IDLE-HOG pid {h['pid']} {h['user']} {h['rss_gb']} GB idle {h['idle_min']} min: {h['cmd'][:80]}")


def find(name: str, project: str | None, dirs) -> list[tuple[Path, dict]]:
    """Jobs called name (or with that id) that the caller may see: all for root, its own for another account."""
    me = os.geteuid()
    out = []
    for d in dirs:
        items = pending_files(None if me == 0 else me) if d == PENDING else jobs(d)
        out += [(f, j) for f, j in items if (j["name"] == name or f.stem == name) and (project is None or j["project"] == project)]
    return out


def cmd_cancel(a):
    hits = find(a.name, a.project, (PENDING, RUNNING))
    if not hits:
        sys.exit(f"no pending or running job {a.name}" + ("" if os.geteuid() == 0 else " of yours (others' jobs: ask the "
                                                          "admin to run `sudo jobq cancel`)"))
    cg_root_cli()
    for f, j in hits:
        if f.parent == PENDING:
            f.unlink(missing_ok=True)
            print("cancelled", j["project"] + "/" + j["name"], f.stem)
        elif os.geteuid() == 0:
            j["killed"] = "cancelled"
            save_record(f, j)
            kill_job(f.stem, j)
            print("cancelled", j["project"] + "/" + j["name"], f.stem)
        else:
            write_file(PENDING / f"{f.stem}.cancel", "", 0o600)
            print(f"cancel requested for {j['project']}/{j['name']} ({f.stem}): the daemon stops it within {GUARD_S} s")


def cmd_wait(a):
    while find(a.name, a.project, (PENDING, RUNNING)):
        time.sleep(a.poll)
    done = find(a.name, a.project, (DONE,))
    if not done:
        sys.exit(f"no job {a.name}")
    j = done[-1][1]
    print(f"{j['project']}/{j['name']} rc {j['rc']} log {j.get('log')}")
    sys.exit(0 if j["rc"] == 0 else 1)


def cmd_log(a):
    hits = find(a.name, a.project, (RUNNING, DONE))
    if not hits:
        sys.exit(f"no started job {a.name}")
    log = hits[-1][1]["log"]
    print(f"==> {log}")
    sys.stdout.flush()
    subprocess.run(["tail", "-n", str(a.lines), log])


# ---- daemon

def finish(f: Path, j: dict, rc, log, reason=None):
    cg = job_cg(f.stem)
    if cg is not None and cg.is_dir():
        try:
            j["peak_ram_gb"] = round(int((cg / "memory.peak").read_text()) / 1024 ** 3, 2)
            j["peak_swap_gb"] = round(int((cg / "memory.swap.peak").read_text()) / 1024 ** 3, 2)
        except (OSError, ValueError):
            pass
        n = cg_kill(cg)
        if n:
            log.write(f"{now()} killed {n} leftover processes of {j['name']}\n")
    if reason:
        j["killed"] = reason
    j["rc"], j["ended"] = rc, now()
    j.pop("env", None)
    save_record(DONE / f.name, j)
    f.unlink(missing_ok=True)
    log.write(f"{now()} end {j['project']}/{j['name']} rc {rc}{' (' + j['killed'] + ')' if j.get('killed') else ''}\n")


REJECTED: set[str] = set()     # pending entries already reported (one that can't be removed is reported once)


def reject(f: Path, stem: str, why: str, log, record: bool = True):
    """A pending file that can never become a job: removed, with a 'rejected' record for its owner (unless its id
    belongs to another job)."""
    try:
        uid = f.lstat().st_uid
    except OSError:
        return
    if f.name not in REJECTED:
        REJECTED.add(f.name)
        log.write(f"{now()} rejected {f.name} of {user_name(uid)}: {why}\n")
        rec = DONE / f"{stem}.json"
        if record and not rec.exists():
            save_record(rec, {"name": stem.split("_", 1)[1], "project": "-", "uid": uid, "user": user_name(uid),
                              "rc": f"rejected: {why}", "added": now(), "started": None, "ended": now(),
                              "threads": 0, "mem": 0.0})
    try:
        f.unlink()
        REJECTED.discard(f.name)
    except OSError:
        pass


def intake(log) -> list[tuple[Path, dict]]:
    """Valid pending jobs. A file that can never become a job is removed (with a record); a daemon that is not root
    leaves other accounts' files alone."""
    try:
        entries = sorted(os.scandir(PENDING), key=lambda e: e.name)
    except OSError:
        return []
    me, out = os.geteuid(), []
    for e in entries:
        m = re.fullmatch(rf"({STEM})\.json", e.name)
        if not m:
            continue
        stem, f = m[1], Path(e.path)
        try:
            if me != 0 and e.stat(follow_symlinks=False).st_uid != me:
                continue
            if any(os.path.lexists(p) for p in (RUNNING / e.name, DONE / e.name, LOGS / f"{stem}.log",
                                                LOGS / f"{stem}.rc")):
                reject(f, stem, "this job id is already used", log, record=False)
                continue
            out.append((f, parse_pending(f, stem)))
        except Reject as r:
            reject(f, stem, str(r), log)
        except OSError:
            continue
    return out


def handle_cancels(log):
    """Cancel requests (pending/<id>.cancel, made by `jobq cancel` for a running job): honoured only when the file's
    owner is the job's owner or root. The request is removed either way."""
    try:
        entries = [e for e in os.scandir(PENDING) if e.name.endswith(".cancel")]
    except OSError:
        return
    for e in entries:
        f = Path(e.path)
        m = re.fullmatch(rf"({STEM})\.cancel", e.name)
        try:
            if not m:
                raise Reject("not a job id")
            st, _ = read_job_file(f, 4096)
            rf = RUNNING / f"{m[1]}.json"
            j = load(rf)
            if not isinstance(j, dict):
                raise Reject("no such running job")
            if st.st_uid not in (0, j.get("uid")):
                raise Reject(f"{user_name(st.st_uid)} does not own this job")
            j["killed"] = "cancelled"
            save_record(rf, j)
            kill_job(m[1], j)
            log.write(f"{now()} cancel {j['project']}/{j['name']} (asked by {user_name(st.st_uid)})\n")
        except Reject as r:
            log.write(f"{now()} ignored cancel request {e.name}: {r}\n")
        try:
            f.unlink()
        except OSError:
            pass


def sweep_cgroups(running: set[str]):
    """Kill and remove job cgroups that no running job owns (leftovers of finished or lost jobs)."""
    if CG_ROOT is None:
        return
    for cg in CG_ROOT.glob("job-*"):
        if cg.name[4:] not in running:
            cg_kill(cg)
            try:
                cg.rmdir()
            except OSError:
                pass


def scan_hogs(seen: dict) -> list[dict]:
    """Processes outside the queue that hold > HOG_RAM_GB and used no CPU for HOG_IDLE_MIN minutes (report only)."""
    t, hogs, live = time.time(), [], set()
    for d in os.listdir("/proc"):
        if not d.isdigit():
            continue
        pid = int(d)
        rss, cpu = proc_rss_cpu(pid)
        if rss < HOG_RAM_GB:
            continue
        try:
            if "jobq" in open(f"/proc/{pid}/cgroup").read():
                continue
            uid = os.stat(f"/proc/{pid}").st_uid
            cmd = open(f"/proc/{pid}/cmdline").read().replace("\0", " ").strip()
        except OSError:
            continue
        live.add(pid)
        last_cpu, since = seen.get(pid, (None, t))
        if last_cpu is None or cpu - last_cpu > 1.0:
            since = t
        seen[pid] = (cpu, since)
        idle = (t - since) / 60
        if idle >= HOG_IDLE_MIN:
            hogs.append({"pid": pid, "user": user_name(uid), "rss_gb": round(rss, 1), "idle_min": int(idle), "cmd": cmd})
    for pid in set(seen) - live:
        del seen[pid]
    return hogs


def mem_guard(g: dict, log):
    """Free RAM below FREEZE_BELOW_GB: freeze a CPU job and push its memory to swap: the fastest-growing job holding more
    than GROWER_GB, else the job furthest (> GROWER_GB) over its declaration, else the newest (HIGH jobs last, GPU jobs
    never). The daemon pass resumes it like a waiting job."""
    t, free = time.time(), mem_available_gb()
    run = jobs(RUNNING)
    hist = g.setdefault("hist", {})       # job id -> [(time, RAM GB)] over the last 5 min
    for f, j in run:
        h = hist.setdefault(f.stem, [])
        h.append((t, job_usage(f.stem, j)[0]))
        while h and t - h[0][0] > 300:
            h.pop(0)
    for k in set(hist) - {f.stem for f, _ in run}:
        del hist[k]
    if free < FREEZE_BELOW_GB:
        if t - g.get("last_freeze", 0) < 20 and free > 2.0:     # give the last freeze time to reach swap
            return
        cands = [(f, j, job_usage(f.stem, j)[0]) for f, j in run
                 if job_cg(f.stem) is not None and not j.get("frozen") and j["gpu"] <= 0]
        cands = sorted([c for c in cands if c[2] >= 0.5], key=lambda c: c[1].get("started") or "", reverse=True)
        cands.sort(key=lambda c: bool(c[1].get("high")))
        growth = {c[0].stem: c[2] - hist[c[0].stem][0][1] for c in cands if hist.get(c[0].stem)}
        big = [c for c in cands if c[2] > GROWER_GB and growth.get(c[0].stem, 0) > 0 and not c[1].get("high")]
        if big:
            cands = sorted(big, key=lambda c: growth[c[0].stem], reverse=True)
        else:   # no grower: the job furthest over its declaration (RAM + swap) if that excess is above GROWER_GB
            over = {c[0].stem: c[2] + job_usage(c[0].stem, c[1])[1] - c[1]["mem"] for c in cands}
            over_big = [c for c in cands if over[c[0].stem] > GROWER_GB and not c[1].get("high")]
            if over_big:
                cands = sorted(over_big, key=lambda c: over[c[0].stem], reverse=True)
        if not cands:
            if t - g.get("last_warn", 0) > 600:
                log.write(f"{now()} free RAM {free:.1f} GB but no job can be frozen\n"); g["last_warn"] = t
            return
        f, j, ram = cands[0]
        cg = job_cg(f.stem)
        g["last_freeze"] = t
        try:
            (cg / "cgroup.freeze").write_text("1")
        except OSError as e:
            log.write(f"{now()} cannot freeze {j['name']}: {e}\n"); return
        j["frozen"] = now(); j["shown_gb"] = round(max(j.get("shown_gb", 0), ram + job_usage(f.stem, j)[1]), 1)
        save_record(f, j)
        # push the frozen job's memory to swap in the background (the write blocks until it is reclaimed)
        subprocess.Popen(["/bin/sh", "-c", 'echo "$1" > "$2"', "sh", str(int(ram * 1024 ** 3)), str(cg / "memory.reclaim")],
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd="/", env={"PATH": "/usr/bin:/bin"})
        log.write(f"{now()} free RAM {free:.1f} GB: froze {j['project']}/{j['name']} ({ram:.1f} GB to swap)\n")


def cmd_daemon(a):
    global GUARD_S, IN_DAEMON
    GUARD_S, IN_DAEMON = a.tick or GUARD_S, True
    for d in (PENDING, RUNNING, DONE, LOGS):
        d.mkdir(parents=True, exist_ok=True)
    log = open(Q / "daemon.log", "a", buffering=1)
    old = state().get("pid")
    if old and old != os.getpid() and alive(old) and "jobq" in open(f"/proc/{old}/cmdline").read():
        sys.exit(f"daemon already running (pid {old})")
    if not a.no_cgroups:
        cg_setup(log)
    root = os.geteuid() == 0
    budget = a.budget or THREAD_BUDGET
    log.write(f"{now()} daemon start pid {os.getpid()} as {user_name(os.geteuid())} budget {budget} threads, "
              f"margin {a.margin} GB, CPUs {cpu_ranges(CPUS)}\n")
    if root and CG_ROOT is None:
        log.write(f"{now()} running as root without per-job cgroups: no job will start\n")
    procs: dict[str, subprocess.Popen] = {}
    progress: dict[str, tuple[float, float]] = {}   # job id -> (CPU seconds, time CPU last advanced)
    seen_hogs: dict[int, tuple] = {}
    guard: dict = {}
    for f, j in jobs(RUNNING):      # running jobs get the current RAM cap and CPU weight
        cg = job_cg(f.stem)
        if cg is not None and cg.is_dir():
            try:
                (cg / "memory.max").write_text(str(int(ram_limit(j) * 1024 ** 3)))
            except OSError:
                pass
            cg_weight(cg, j["threads"])
    cpu_hist: dict[str, list[tuple[float, float]]] = {}   # job id -> [(time, CPU seconds)] over the last RAMP_MIN
    hogs: list[dict] = []
    last_gpu_start, tick, passes = 0.0, 0, 0
    while True:
        handle_cancels(log)
        # reap finished jobs and kill stalled ones
        for f, j in jobs(RUNNING):
            p = procs.get(f.stem)
            rc = p.poll() if p is not None else (None if job_alive(f.stem, j) else "lost")
            if rc is not None:
                r = read_rc(f.stem, j)
                finish(f, j, rc if r is None else r, log)
                procs.pop(f.stem, None); progress.pop(f.stem, None)
                continue
            ram, _, cpu = job_usage(f.stem, j)
            if j.get("frozen"):     # frozen by the memory guard: no CPU on purpose
                progress[f.stem] = (cpu, time.time())
                continue
            last_cpu, since = progress.get(f.stem, (-1.0, time.time()))
            if cpu - last_cpu > 0.01 * (time.time() - since) or ram < STALL_RAM_GB:
                progress[f.stem] = (cpu, time.time())
                if j.get("stalled_since"):
                    j.pop("stalled_since"); save_record(f, j)
                continue
            if not j.get("stalled_since") and time.time() - since > 600:
                j["stalled_since"] = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(since)); save_record(f, j)
                log.write(f"{now()} {j['project']}/{j['name']} no CPU progress for 10 min, holds {ram:.1f} GB\n")
            if j.get("stall_min", 60) > 0 and time.time() - since > 60 * j.get("stall_min", 60):
                j["killed"] = f"stalled {j['stall_min']} min holding {ram:.1f} GB"
                save_record(f, j)
                log.write(f"{now()} killing {j['project']}/{j['name']}: {j['killed']}\n")
                kill_job(f.stem, j)
        # reap exited children nobody waits for (jobs adopted across a RELOAD, background memory.reclaim writers)
        tracked = {p.pid for p in procs.values()}
        for d in os.listdir("/proc"):
            if d.isdigit() and int(d) not in tracked:
                try:
                    st = open(f"/proc/{d}/stat").read().rsplit(")", 1)[1].split()
                    if st[0] == "Z" and int(st[1]) == os.getpid():
                        os.waitpid(int(d), os.WNOHANG)
                except (OSError, IndexError, ValueError):
                    pass
        running = jobs(RUNNING)
        sweep_cgroups({f.stem for f, _ in running})
        usage = {f.stem: job_usage(f.stem, j) for f, j in running}
        t_now = time.time()
        for f, j in running:
            h = cpu_hist.setdefault(f.stem, [])
            h.append((t_now, usage[f.stem][2]))
            while len(h) > 1 and t_now - h[0][0] > 60 * RAMP_MIN:
                h.pop(0)
        for k in set(cpu_hist) - {f.stem for f, _ in running}:
            del cpu_hist[k]

        def cores(f, j) -> float:
            """Cores a running job reserves: its declared threads for RAMP_MIN after its start or last resume, then
            the cores it used over the last RAMP_MIN (since the start if the daemon has less history)."""
            if j.get("frozen"):
                return 0.0
            since = max(ts(j["started"]), ts(j["resumed"]) if j.get("resumed") else 0.0)
            if t_now - since < 60 * RAMP_MIN:
                return float(j["threads"])
            h = cpu_hist[f.stem]
            t0, c0 = h[0] if t_now - h[0][0] > 60 else (since, 0.0)
            return round(max(0.0, (usage[f.stem][2] - c0) / max(1.0, t_now - t0)), 1)
        reserved = {f.stem: cores(f, j) for f, j in running}
        threads = sum(reserved.values())
        for f, j in running:     # a frozen job has shown that it needs at least its RAM + swap
            ram, swap, _ = usage[f.stem]
            if j.get("frozen") and ram + swap > j.get("shown_gb", 0) + 0.1:
                j["shown_gb"] = round(ram + swap, 1); save_record(f, j)

        def reserve(j, u):
            """RAM a running job holds or may still take: after a freeze its whole known size; its declaration for
            RAMP_MIN after its start or last resume; afterwards its real use."""
            if j.get("shown_gb"):
                return max(u, known_size(j))
            since = max(ts(j["started"]), ts(j["resumed"]) if j.get("resumed") else 0.0)
            return max(u, charge(j)) if t_now - since < 60 * RAMP_MIN else u
        live = [(j, usage[f.stem][0]) for f, j in running if not j.get("frozen")]
        free_now = mem_available_gb()
        avail = free_now - sum(reserve(j, u) - u for j, u in live)
        empty_queue_free = free_now + sum(u[0] for u in usage.values())   # RAM free if every queue job ended

        def take(f, j):
            """RAM a pending job is counted for when it starts (its declaration), or a frozen job when it resumes (its
            known size)."""
            return known_size(j) - usage[f.stem][0] if j.get("frozen") else charge(j)

        def need(f, j):
            """Free RAM a job needs to start or resume. A resume must leave free RAM above the freeze line (plus the
            margin), or the memory guard freezes the job again within minutes."""
            if not j.get("frozen"):
                return take(f, j) + a.margin
            # a job too big for the machine resumes alone (the part above its cap stays in swap)
            return min(take(f, j) + FREEZE_BELOW_GB + a.margin, empty_queue_free - usage[f.stem][0] - 0.5)

        # anti-starvation: a frozen job, a high-priority job, or one that waited STARVE_MIN for RAM or threads (and
        # would fit in an empty queue) is "urgent"; once an urgent job cannot start, it gets a reserved start and later
        # jobs start ahead of it only if they end before that time or leave it enough RAM
        def urgent(j):
            if j.get("frozen") or j.get("high"):
                return True
            return (time.time() - ts(j["added"]) > 60 * STARVE_MIN
                    and empty_queue_free >= charge(j) + a.margin)
        # (expected end, RAM given back at the end, spare_of) of each running job, for the blocked urgent job's reserved
        # start; a job started in a blocker's spare RAM does not count as giving RAM back to that blocker
        releases = [(end_ts(j), reserve(j, u), reserved[f.stem], j.get("spare_of")) for f, j in running if not j.get("frozen")
                    for u in [usage[f.stem][0]]]
        waiting, blocker = {}, None
        shadow, spare, spare_thr = None, 0.0, 0.0   # blocker's reserved start (None: no backfill), RAM / cores spare then
        allow_h = SHORT_H     # jobs up to this long may start ahead of the blocker regardless of its reserved start
        paused = (Q / "PAUSE").exists()
        pending = intake(log)
        # frozen jobs first (oldest first): they are waiting jobs whose size is known
        frozen = sorted([(f, j) for f, j in running if j.get("frozen")], key=lambda fj: fj[1].get("started") or "")
        for f, j in frozen + sorted(pending, key=lambda fj: (not fj[1].get("high"), not urgent(fj[1]), fj[1]["added"],
                                                              fj[0].name)):
            why, fz = None, bool(j.get("frozen"))
            took = take(f, j)
            if paused and not fz:
                why = "PAUSE file"
            elif root and CG_ROOT is None and not fz:
                why = "no per-job cgroups (the daemon is not running in jobq.service)"
            elif blocker and not (shadow is not None and (not fz and j.get("time_h")
                                                         and (time.time() + 3600 * j["time_h"] <= shadow
                                                              or j["time_h"] <= allow_h)
                                                         or took <= spare and j["threads"] <= spare_thr)):
                why = f"{blocker} (waiting longer)"
            elif threads + j["threads"] > budget and threads > 0:
                why = f"threads ({threads:.1f} of {budget} cores reserved)"
            elif fz and time.time() - ts(j["frozen"]) < 60:
                why = "just frozen"
            elif avail < need(f, j):
                why = f"memory (needs {need(f, j):.1f} GB, {avail:.1f} GB free)"
            elif not fz and j["gpu"] > 0 and (time.time() - last_gpu_start < 180 or gpu_free_mb() < j["gpu"] + 500):
                # GPU memory is reported lazily by a just-started job: leave 3 min between GPU starts
                why = "GPU memory"
            if why:
                waiting[f.stem] = why
                if (fz or not paused) and not blocker and urgent(j) and why.startswith(("memory", "threads")):
                    blocker = f"{j['project']}/{j['name']}"
                    allow_h = max(SHORT_H, SHORT_SHARE * (j.get("time_h") or 0.0))
                    # reserve its start: the first time enough running jobs have ended for both its RAM and its threads
                    free_then, thr_then, shadow = avail, budget - threads, float("inf")
                    for e, back, back_thr, of in sorted(releases, key=lambda r: r[:2]):
                        if of == blocker:
                            continue
                        free_then += back; thr_then += back_thr
                        if free_then >= need(f, j) and thr_then >= j["threads"]:
                            shadow, spare, spare_thr = e, free_then - need(f, j), thr_then - j["threads"]
                            break
                    why += ("; reserved start ~" + time.strftime("%m-%d %H:%M", time.localtime(shadow))
                            if shadow < float("inf") else "; start time unknown (running jobs without --time)")
                    why += f"; jobs up to {dur(allow_h)} may go first"
                    waiting[f.stem] = why
                continue
            if blocker:
                if not fz and j.get("time_h") and (time.time() + 3600 * j["time_h"] <= shadow or j["time_h"] <= allow_h):
                    j["early"] = blocker
                else:
                    spare -= took; spare_thr -= j["threads"]
                    j["spare_of"] = blocker
            if fz:
                try:
                    (job_cg(f.stem) / "cgroup.freeze").write_text("0")
                except (OSError, TypeError) as e:
                    log.write(f"{now()} cannot thaw {j['name']}: {e}\n")
                j["frozen_min"] = j.get("frozen_min", 0) + int((time.time() - ts(j["frozen"])) / 60)
                j.pop("frozen"); j["resumed"] = now(); save_record(f, j)
                threads += j["threads"]; avail -= took
                releases.append((end_ts(j), reserve(j, usage[f.stem][0]), float(j["threads"]), j.get("spare_of")))
                log.write(f"{now()} resumed {j['project']}/{j['name']} (shown size {j['shown_gb']:.1f} GB, "
                          f"free {avail + took:.1f} GB)\n")
                continue
            if j["gpu"] > 0:
                last_gpu_start = time.time()
            logf = str(LOGS / f"{f.stem}.log")
            try:
                cg = cg_job(f.stem, ram_limit(j), j["threads"])
                p = spawn(f.stem, j, cg)
            except Exception as e:
                finish(f, j | {"started": now(), "log": logf}, f"failed to start: {e}", log)
                continue
            j.pop("env", None)      # the record does not keep the job's environment
            j |= {"pid": p.pid, "started": now(), "log": logf, "cgroup": str(cg) if cg else None}
            save_record(RUNNING / f.name, j); f.unlink(missing_ok=True); procs[f.stem] = p
            threads += j["threads"]; avail -= charge(j)
            releases.append((end_ts(j), charge(j), float(j["threads"]), j.get("spare_of")))
            log.write(f"{now()} start {j['project']}/{j['name']} as {j['user']} pid {p.pid} thr {j['threads']} "
                      f"mem {j['mem']} cap {ram_limit(j):.1f} GB (free {avail + charge(j):.1f} GB, threads now {threads})\n")
        if tick % 10 == 0:
            hogs = scan_hogs(seen_hogs)
        tick += 1
        st = {"pid": os.getpid(), "heartbeat": time.time(), "budget": budget, "cpus": cpu_ranges(CPUS),
              "reserved": reserved, "cgroups": CG_ROOT is not None, "cg_root": str(CG_ROOT) if CG_ROOT else None,
              "waiting": waiting, "hogs": hogs}
        try:
            st["status"] = status_dict(10, st, [(f, j) for f, j in pending if os.path.lexists(f)])
            write_file(Q / "QUEUE.md", render_md(st["status"]))
        except Exception as e:
            log.write(f"{now()} QUEUE.md not written: {e}\n")
        save(Q / "state.json", st)
        passes += 1
        if a.passes and passes >= a.passes:
            return
        if (Q / "RELOAD").exists():
            (Q / "RELOAD").unlink()
            log.write(f"{now()} reloading\n"); log.flush()
            os.execv(sys.executable, sys.orig_argv)
        for _ in range(6):     # memory guard and cancel requests every GUARD_S between the full passes
            time.sleep(GUARD_S)
            mem_guard(guard, log)
            handle_cancels(log)


def proc_uid(pid: int) -> int:
    """Real uid of a process (all four uids must agree: a job process never changes them)."""
    for line in open(f"/proc/{pid}/status"):
        if line.startswith("Uid:"):
            ids = {int(x) for x in line.split()[1:]}
            if len(ids) != 1:
                raise Reject("its process has mixed uids")
            return ids.pop()
    raise Reject("no uid")


def cmd_takeover(a):
    """Hand the running jobs of an older jobq (whose daemon ran as a user, state in OLD_DIR) to this root daemon. Run by
    install.sh while no daemon runs. A job is taken over only if its main process still runs in its cgroup; it is
    recorded under the uid that process runs as (never a field of the old record), keeping its log and exit-code
    files in the old folder. Pending jobs are not taken over: their owners resubmit them. With --check nothing is
    written, and the exit code is 1 if a running job could not be taken over."""
    if os.geteuid() != 0:
        sys.exit("run as root")
    old, cgr = Path(a.src), Path(a.cgroup)
    if not a.check:
        for d in (PENDING, RUNNING, DONE, LOGS):
            d.mkdir(parents=True, exist_ok=True)
    bad = 0
    for e in sorted(os.scandir(old / "running"), key=lambda e: e.name):
        m = re.fullmatch(rf"({STEM})\.json", e.name)
        if not m:
            continue
        stem = m[1]
        try:
            _, data = read_job_file(Path(e.path), others_may_write=True)   # the old folder was writable by others
            raw = json.loads(data)
            j = validate(raw)
            pid = raw.get("pid")
            if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 1:
                raise Reject("no pid")
            if str(pid) not in (cgr / f"job-{stem}" / "cgroup.procs").read_text().split():
                raise Reject(f"its process {pid} is not running in its cgroup")
            uid = proc_uid(pid)
            if not UID_MIN <= uid < UID_MAX:
                raise Reject(f"it runs as uid {uid}")
            time.strptime(raw.get("started"), "%Y-%m-%d %H:%M:%S")
            if (RUNNING / e.name).exists():
                print(f"already taken over: {j['project']}/{j['name']}")
                continue
            j.pop("env", None)
            rec = j | {"uid": uid, "user": user_name(uid), "pid": pid, "started": raw["started"], "added": raw.get("added"),
                       "log": str(old / "logs" / f"{stem}.log"), "rc_file": str(old / "logs" / f"{stem}.rc"),
                       "cgroup": str(cgr / f"job-{stem}"), "taken_over": now()}
            for k in ("frozen", "resumed", "stalled_since"):
                try:
                    time.strptime(raw.get(k), "%Y-%m-%d %H:%M:%S")
                    rec[k] = raw[k]
                except (TypeError, ValueError):
                    pass
            if rec.get("frozen"):
                rec["shown_gb"] = num_field(raw, "shown_gb", 0.0, 0, 1e5)
            if isinstance(raw.get("frozen_min"), int) and not isinstance(raw.get("frozen_min"), bool):
                rec["frozen_min"] = raw["frozen_min"]
            try:
                time.strptime(rec["added"], "%Y-%m-%d %H:%M:%S")
            except (TypeError, ValueError):
                rec["added"] = rec["started"]
            if not a.check:
                save_record(RUNNING / e.name, rec)
            print(f"{'can take over' if a.check else 'taken over'}: {j['project']}/{j['name']} pid {pid}, "
                  f"runs as {user_name(uid)}")
        except (Reject, OSError, ValueError, TypeError) as r:
            bad += 1
            print(f"NOT taken over: {e.name}: {r}")
    for e in sorted(os.scandir(old / "pending"), key=lambda e: e.name) if (old / "pending").is_dir() else []:
        print(f"not taken over (pending; its owner resubmits it): {e.name}")
    if a.check and bad:
        sys.exit(1)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sp = ap.add_subparsers(dest="cmd", required=True)
    p = sp.add_parser("add", help="queue a job")
    p.add_argument("--name", required=True)
    p.add_argument("--threads", type=int, default=1)
    p.add_argument("--mem", type=float, default=2.0, help="peak host RAM in GB, not GPU memory (above 50 GB the rest goes to swap)")
    p.add_argument("--gpu", type=float, default=0.0, help="GPU memory in MB (0: no GPU)")
    p.add_argument("--time", type=hours, default=0.0,
                   help="expected run time (30m, 6h, 2d); lets the job start ahead of a waiting big job if it ends first")
    p.add_argument("--high", action="store_true", help="high priority: starts before all normal jobs")
    p.add_argument("--ram", type=float, default=0.0, help="override the RAM cap in GB (beyond it the job swaps)")
    p.add_argument("--stall-min", type=int, default=60, help="kill after this many minutes without CPU use (0: never)")
    p.add_argument("--project", help="project tag (default: first folder of --cwd below the projects root)")
    p.add_argument("--cwd", default=os.getcwd())
    p.add_argument("command", nargs=argparse.REMAINDER)
    p = sp.add_parser("status", help="show the queue")
    p.add_argument("--json", action="store_true")
    p.add_argument("--md", action="store_true", help="as Markdown (the daemon writes this to QUEUE.md every 30 s)")
    p.add_argument("--all", action="store_true", help="all finished jobs you may see, not only the last 10")
    for c in ("cancel", "wait", "log"):
        p = sp.add_parser(c)
        p.add_argument("name", help="job name or id")
        p.add_argument("--project")
        if c == "wait":
            p.add_argument("--poll", type=int, default=30)
        if c == "log":
            p.add_argument("-n", "--lines", type=int, default=40)
    p = sp.add_parser("daemon")
    p.add_argument("--budget", type=int, default=0, help=f"thread budget (default {THREAD_BUDGET})")
    p.add_argument("--margin", type=float, default=MARGIN_GB)
    p.add_argument("--no-cgroups", action="store_true", help=argparse.SUPPRESS)    # tests
    p.add_argument("--tick", type=float, default=0, help=argparse.SUPPRESS)        # tests: seconds per guard step
    p.add_argument("--passes", type=int, default=0, help=argparse.SUPPRESS)        # tests: stop after N passes
    p = sp.add_parser("takeover", help="(install.sh) hand the running jobs of an older jobq to this daemon")
    p.add_argument("--from", dest="src", required=True)
    p.add_argument("--cgroup", required=True, help="the jobq.service cgroup folder")
    p.add_argument("--check", action="store_true", help="only check that every running job can be taken over")
    a = ap.parse_args()
    if a.cmd == "add" and a.command and a.command[0] == "--":
        a.command = a.command[1:]
    {"add": cmd_add, "status": cmd_status, "cancel": cmd_cancel, "wait": cmd_wait, "log": cmd_log,
     "daemon": cmd_daemon, "takeover": cmd_takeover}[a.cmd](a)


if __name__ == "__main__":
    main()
