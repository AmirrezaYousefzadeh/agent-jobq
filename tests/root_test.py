#!/usr/bin/env python3
"""Root test of jobq's per-user jobs. Run it before installing (needs root, leaves nothing behind):

    sudo python3 -I -B <checkout>/tests/root_test.py

It creates two throwaway accounts (jobqtest1, jobqtest2), a throwaway queue folder in /var/tmp and a test daemon (the
transient unit jobq-roottest.service in jobq.slice), submits tiny jobs (id, sleep) and forged job files, and checks that
every job runs under its submitter's account and nothing else. At the end it removes the unit, the accounts and the
folder, prints PASS/FAIL per check, and saves the output and the test daemon's log in /var/tmp/jobq-roottest-*.log.
It does not touch the real queue.
"""
import json
import os
import pwd
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

SRC = Path(__file__).resolve().parent.parent / "jobq.py"
UNIT = "jobq-roottest.service"
CG = Path("/sys/fs/cgroup/jobq.slice") / UNIT
U1, U2 = "jobqtest1", "jobqtest2"
PY = ["/usr/bin/python3", "-I", "-B"]
OUT: list[str] = []
FAILS = 0


def say(s: str):
    OUT.append(s)
    print(s, flush=True)


def check(name: str, cond, detail=""):
    global FAILS
    FAILS += not cond
    say(("PASS " if cond else "FAIL ") + name + (f"   [{detail}]" if detail and not cond else ""))


def run(*cmd, user=None, timeout=60):
    if user:
        cmd = ("runuser", "-u", user, "--") + cmd
    return subprocess.run(cmd, capture_output=True, text=True, cwd="/", timeout=timeout)


def wait_for(pred, timeout=40.0, step=0.5):
    t = time.time()
    while time.time() - t < timeout:
        try:
            v = pred()
            if v:
                return v
        except (OSError, ValueError):
            pass
        time.sleep(step)
    return None


def main():
    if os.geteuid() != 0:
        sys.exit("run with sudo")
    for u in (U1, U2):
        try:
            pwd.getpwnam(u)
            sys.exit(f"account {u} already exists (an earlier test run?): remove it first with userdel -r {u}")
        except KeyError:
            pass
    if run("systemctl", "is-active", "-q", UNIT).returncode == 0:
        sys.exit(f"{UNIT} is already running")
    T = Path(tempfile.mkdtemp(prefix="jobq-roottest-", dir="/var/tmp"))
    os.chmod(T, 0o755)
    # like /media on some machines: a default ACL that would give group users access to everything created inside
    run("setfacl", "-m", "d:g:users:rwx", str(T))
    made_users = []
    try:
        for u in (U1, U2):
            r = run("useradd", "-M", "-U", "-G", "users", "-s", "/bin/bash", u)
            if r.returncode:
                sys.exit(f"useradd {u}: {r.stderr}")
            made_users.append(u)
        p1, p2 = pwd.getpwnam(U1), pwd.getpwnam(U2)
        shutil.copy(SRC, T / "jobq.py")
        os.chmod(T / "jobq.py", 0o755)
        (T / "jobq.conf").write_text(json.dumps({"projects_root": str(T / "work")}))
        (T / "pending").mkdir(mode=0o770)
        os.chown(T / "pending", 0, 100)
        os.chmod(T / "pending", 0o1770)
        for d in ("running", "done", "logs", "work", "rootsecret"):
            (T / d).mkdir(mode=0o755)
        os.chmod(T / "rootsecret", 0o700)
        (T / "rootsecret" / "s").write_text("ROOTSECRET\n")
        for u, p in ((U1, p1), (U2, p2)):
            w = T / "work" / u
            w.mkdir(mode=0o700)
            os.chown(w, p.pw_uid, p.pw_gid)
        (T / "work" / U2 / "secret").write_text("SECRET2\n")
        os.chown(T / "work" / U2 / "secret", p2.pw_uid, p2.pw_gid)
        os.chmod(T / "work" / U2 / "secret", 0o600)
        J = str(T / "jobq.py")

        def add(user, name, cmd, cwd=None, *extra):
            return run(*PY, J, "add", "--name", name, "--mem", "0.1", "--cwd", str(cwd or T / "work" / user), *extra,
                       "--", cmd, user=user)

        def record(name, where="done"):
            hits = sorted((T / where).glob(f"*_{name}.json"))
            return json.loads(hits[-1].read_text()) | {"_path": str(hits[-1])} if hits else None

        def log_of(name):
            hits = sorted((T / "logs").glob(f"*_{name}.log"))
            return hits[-1].read_text() if hits else ""

        def daemon_log():
            try:
                return (T / "daemon.log").read_text()
            except OSError:
                return ""

        started = time.strftime("%Y-%m-%d %H:%M:%S")
        r = run("systemd-run", "--unit", UNIT, "--slice", "jobq.slice", "-p", "Delegate=yes", "-p",
                "DelegateSubgroup=daemon", "-p", "KillMode=process", "-p", "UMask=0022", *PY, J, "daemon", "--tick", "0.5")
        check("test daemon starts as a transient delegated unit", r.returncode == 0, r.stderr.strip())
        st = wait_for(lambda: json.loads((T / "state.json").read_text()))
        check("daemon writes state.json", st)
        check("daemon has per-job cgroups", st and st.get("cgroups"), daemon_log()[-500:])

        # 1. a normal job runs as its submitter, nothing more
        cmd = (f"id -u; id -g; id -G; touch out1; stat -c %U out1; cat {T}/rootsecret/s || echo DENIED_ROOT; "
               f"cat {T}/work/{U2}/secret || echo DENIED_U2; grep -E '^(Uid|Gid|CapEff):' /proc/self/status; "
               f"cat /proc/self/cgroup")
        r = add(U1, "who", cmd)
        check("submit as jobqtest1", r.returncode == 0, r.stderr.strip())
        rec = wait_for(lambda: record("who"))
        lg = log_of("who").split("\n")
        check("job ran (rc 0)", rec and rec.get("rc") == 0, rec)
        check("job ran with jobqtest1's uid", lg[0:1] == [str(p1.pw_uid)], lg[:3])
        check("job ran with jobqtest1's gid", lg[1:2] == [str(p1.pw_gid)], lg[:3])
        check("job has jobqtest1's groups (incl. users)", len(lg) > 2 and set(lg[2].split()) == {str(p1.pw_gid), "100"}, lg[:3])
        check("file made by the job belongs to jobqtest1", U1 in lg, lg)
        check("job cannot read a root-only file", "DENIED_ROOT" in lg and "ROOTSECRET" not in lg, lg)
        check("job cannot read another account's file", "DENIED_U2" in lg and "SECRET2" not in lg, lg)
        check("job has no capabilities", any(x.split() == ["CapEff:", "0000000000000000"] for x in lg), lg)
        check("all four uids are jobqtest1's", any(x.split() == ["Uid:"] + [str(p1.pw_uid)] * 4 for x in lg), lg)
        check("job runs in its own cgroup", any(x.startswith("0::") and f"/{UNIT}/job-" in x for x in lg), lg)
        if rec:
            s = os.stat(rec["_path"])
            check("record: root-owned, group jobqtest1, mode 640", (s.st_uid, s.st_gid, s.st_mode & 0o777) == (0, p1.pw_gid, 0o640),
                  (s.st_uid, s.st_gid, oct(s.st_mode)))
            check("record keeps no environment", "env" not in rec)
            lf = sorted((T / "logs").glob("*_who.log"))[-1]
            s = os.stat(lf)
            check("log: owned by jobqtest1, mode 600", (s.st_uid, s.st_mode & 0o777) == (p1.pw_uid, 0o600))
            check("jobqtest2 cannot read jobqtest1's record", run("cat", rec["_path"], user=U2).returncode != 0)
            check("jobqtest2 cannot read jobqtest1's log", run("cat", str(lf), user=U2).returncode != 0)
            r = run(*PY, J, "log", "who", user=U1)
            check("jobqtest1 reads its own log with jobq log", str(p1.pw_uid) in r.stdout, r.stdout + r.stderr)
            r = run(*PY, J, "log", "who", user=U2)
            check("jobqtest2 cannot find jobqtest1's job with jobq log", r.returncode != 0)

        # 2. the job's folder is entered as the job's account
        add(U1, "nocwd", "echo should-not-run", T / "work" / U2)
        rec = wait_for(lambda: record("nocwd"))
        check("folder the account cannot enter: rc 126", rec and rec.get("rc") == 126, rec)
        check("... and the command did not run", "should-not-run" not in log_of("nocwd"))

        # 3. forged job files
        r = run("touch", str(T / "PAUSE"))
        tmpl = {"name": "x", "project": "p", "threads": 1, "mem": 0.1, "gpu": 0, "high": False, "time_h": 0, "ram": 0,
                "stall_min": 60, "cwd": str(T / "work" / U2), "cmd": ["id -u"], "env": {"PATH": "/usr/bin:/bin"}}

        def put(user, fname, job, mode=0o600):
            code = ("import json, os, sys; f = sys.argv[1]; fd = os.open(f, os.O_WRONLY | os.O_CREAT | os.O_EXCL, "
                    "int(sys.argv[3], 8)); os.write(fd, sys.argv[2].encode()); os.fchmod(fd, int(sys.argv[3], 8))")
            return run(*PY, "-c", code, str(T / "pending" / fname), json.dumps(job), oct(mode), user=user)

        put(U2, "1001_forged.json", tmpl | {"name": "forged", "uid": p1.pw_uid, "user": U1, "cgroup": "/etc",
                                            "pid": 1, "frozen": "2026-01-01 00:00:00", "shown_gb": 1})
        put(U2, "1002_open.json", tmpl | {"name": "open"}, 0o666)
        run("ln", "-s", str(T / "jobq.conf"), str(T / "pending" / "1003_sym.json"), user=U2)
        run("mkfifo", str(T / "pending" / "1004_fifo.json"), user=U2)
        r = run("ln", "/etc/hostname", str(T / "pending" / "1005_hl.json"), user=U2)
        check("hard link to a file one does not own is refused by the kernel", r.returncode != 0)
        put(U2, "own.json", tmpl | {"name": "hl2"})
        os.rename(T / "pending" / "own.json", T / "work" / U2 / "own.json")
        run("ln", str(T / "work" / U2 / "own.json"), str(T / "pending" / "1006_hl2.json"), user=U2)
        put(U2, "1007_x;touch jobq_pwned.json", tmpl | {"name": "meta"})
        put(U2, "1_$(touch jobq_pwned2).json", tmpl | {"name": "meta2"})
        fd = os.open(T / "pending" / "1008_rootjob.json", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        os.write(fd, json.dumps(tmpl | {"name": "rootjob"}).encode()); os.close(fd)
        # a pending job of jobqtest1 that jobqtest2 tries to read, remove or replace
        add(U1, "victim", "id -u")
        victim = sorted((T / "pending").glob("*_victim.json"))[-1]
        check("pending file is private (0600)", victim.stat().st_mode & 0o777 == 0o600)
        check("jobqtest2 cannot read jobqtest1's pending job", run("cat", str(victim), user=U2).returncode != 0)
        check("jobqtest2 cannot remove it", run("rm", "-f", str(victim), user=U2).returncode != 0 and victim.exists())
        put(U2, "mine.json", tmpl | {"name": "mine"})
        r = run("mv", "-f", str(T / "pending" / "mine.json"), str(victim), user=U2)
        check("jobqtest2 cannot replace it", r.returncode != 0 and '"victim"' in victim.read_text())
        run("rm", "-f", str(T / "pending" / "mine.json"), user=U2)
        os.unlink(T / "PAUSE")
        for n in ("open", "sym", "fifo", "hl2", "rootjob"):
            rec = wait_for(lambda: record(n), 20)
            check(f"forged file '{n}' rejected", rec and str(rec.get("rc", "")).startswith("rejected"), rec)
        rec = wait_for(lambda: record("forged"))
        check("forged uid field ignored: job ran as its file's owner (jobqtest2)",
              rec and rec.get("uid") == p2.pw_uid and log_of("forged").split("\n")[0] == str(p2.pw_uid), (rec, log_of("forged")))
        check("forged cgroup/pid fields ignored", rec and rec.get("cgroup", "").endswith("/job-1001_forged") and rec.get("pid") != 1, rec)
        rec = wait_for(lambda: record("victim"))
        check("jobqtest1's pending job then ran as jobqtest1", rec and log_of("victim").split("\n")[0] == str(p1.pw_uid))
        time.sleep(2)
        check("file names with shell characters are ignored", (T / "pending" / "1007_x;touch jobq_pwned.json").exists()
              and not any(Path(d, n).exists() for d in ("/", T, T / "pending") for n in ("jobq_pwned", "jobq_pwned2")))
        check("daemon still running after forged files", run("systemctl", "is-active", "-q", UNIT).returncode == 0)

        # 4. cancel: only the job's owner
        add(U1, "sleeper", "sleep 300")
        rec = wait_for(lambda: record("sleeper", "running"))
        check("long job starts", rec)
        stem = Path(rec["_path"]).stem if rec else "x"
        put(U2, f"{stem}.cancel", {})        # mode 0600, so the owner check (not the mode check) decides
        time.sleep(3)
        check("cancel request from another account is ignored", record("sleeper", "running") is not None
              and not (T / "pending" / f"{stem}.cancel").exists() and "does not own" in daemon_log())
        r = run(*PY, J, "cancel", "sleeper", user=U2)
        check("jobq cancel of another account's job finds nothing", r.returncode != 0, r.stdout)
        r = run(*PY, J, "cancel", "sleeper", user=U1)
        rec = wait_for(lambda: record("sleeper"), 20)
        check("owner's jobq cancel stops it", rec and rec.get("killed") == "cancelled", (r.stdout, r.stderr, rec))

        # 5. status of another account: the list without commands or folders (the snapshot is up to one pass old)
        wait_for(lambda: '"sleeper"' in run(*PY, J, "status", "--json", user=U2).stdout, 20)
        r = run(*PY, J, "status", "--json", user=U2)
        try:
            s = json.loads(r.stdout)
            names = {d["name"] for d in s["done"]}
            entries = s["running"] + s["pending"] + s["done"]
            check("status lists other accounts' jobs", "sleeper" in names and any(d.get("user") == U1 for d in s["done"]),
                  names)
            check("status shows no commands, folders or environment",
                  not any(k in e for e in entries for k in ("cmd", "cwd", "env")) and "sleep 300" not in r.stdout)
        except ValueError:
            check("status --json works for another account", False, r.stderr)
        r = run(*PY, J, "add", "--name", "asroot", "--", "id")
        check("jobq add as root is refused", r.returncode != 0)

        # 6. daemon restart while a job runs (DelegateSubgroup), then RELOAD
        add(U1, "survivor", "sleep 12; echo ok > survived")
        check("job for the restart test starts", wait_for(lambda: record("survivor", "running")))
        r = run("systemctl", "restart", UNIT)
        check("unit restarts while a job cgroup exists", r.returncode == 0, r.stderr.strip())
        time.sleep(3)
        check("unit active after the restart", run("systemctl", "is-active", "-q", UNIT).returncode == 0)
        rec = wait_for(lambda: record("survivor"), 60)
        check("the job survived the restart and was adopted (rc 0)", rec and rec.get("rc") == 0, rec)
        check("... and finished its work", (T / "work" / U1 / "survived").exists())
        check("two daemon starts in the log", daemon_log().count("daemon start") >= 2)
        (T / "RELOAD").touch()
        check("RELOAD re-executes the daemon", wait_for(lambda: "reloading" in daemon_log(), 20))
        time.sleep(2)
        pid = json.loads((T / "state.json").read_text()).get("pid")
        argv = open(f"/proc/{pid}/cmdline").read().split("\0") if pid else []
        check("... keeping python's -I -B", "-I" in argv and "-B" in argv, argv)
        journal = run("journalctl", "-u", UNIT, "--no-pager", "-o", "cat", "--since", started).stdout
        check("no traceback from the test daemon", "Traceback" not in journal and "Traceback" not in daemon_log(),
              journal[-2000:])
    finally:
        run("systemctl", "stop", UNIT)
        try:
            (CG / "cgroup.kill").write_text("1")
        except OSError:
            pass
        time.sleep(1)
        run("systemctl", "reset-failed", UNIT)
        dlog = ""
        try:
            dlog = (T / "daemon.log").read_text()
        except OSError:
            pass
        for u in made_users:
            if run("userdel", u).returncode:
                time.sleep(3)
                r = run("userdel", u)
                if r.returncode:
                    say(f"NOTE: could not remove the test account {u}: {r.stderr.strip()} (remove it with: userdel {u})")
        shutil.rmtree(T, ignore_errors=True)
        say(f"RESULT {'ALL PASSED' if FAILS == 0 else f'{FAILS} FAILED'}")
        f = Path(f"/var/tmp/jobq-roottest-{time.strftime('%Y%m%d-%H%M%S')}.log")
        fd = os.open(f, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o644)
        os.write(fd, ("\n".join(OUT) + "\n\n---- test daemon log\n" + dlog).encode())
        os.close(fd)
        print(f"saved: {f}")


if __name__ == "__main__":
    main()
    sys.exit(1 if FAILS else 0)
