#!/usr/bin/env bash
# Install or update jobq as a root system service (systemd, cgroup v2). The daemon runs as root and starts every job
# under the account that submitted it. Run it from the source checkout:
#   sudo bash <checkout>/systemd/install.sh [--dir DIR] [--projects-root DIR] [--group G] [--exclusive-swap]
#                                           [--queue-ram-gb N] [--takeover OLD_DIR]
# --dir DIR           : root-owned folder for the program and the queue state (default /opt/jobq)
# --projects-root DIR : a job's project tag is the first folder of its working dir below DIR (default: the folder that
#                       holds the checkout)
# --group G           : only members of this group may submit jobs (default users)
# --exclusive-swap    : disable swap for system.slice and user.slice, so queue jobs are the only processes that swap
# --queue-ram-gb N    : RAM cap of all queue jobs together (default: total RAM - 5 GB); beyond it they page to swap.
#                       An existing jobq.slice is kept unless this is given.
# --takeover OLD_DIR  : switch from an older jobq whose daemon ran as a user with its state in OLD_DIR. Its running jobs
#                       carry on under the new daemon (their log stays in OLD_DIR/logs); pending ones are not taken over.
# Running it again after a code change copies the program, and the daemon reloads it; running jobs continue.
set -euo pipefail
umask 022
[ "$(id -u)" = 0 ] || { echo "run with sudo"; exit 1; }
SRC="$(cd "$(dirname "$0")/.." && pwd -P)"
DIR=/opt/jobq; PROJ=""; GROUP=users; EXCL=0; QRAM=""; OLD=""
while [ $# -gt 0 ]; do
  case "$1" in
    --dir) DIR="$2"; shift ;;
    --projects-root) PROJ="$2"; shift ;;
    --group) GROUP="$2"; shift ;;
    --exclusive-swap) EXCL=1 ;;
    --queue-ram-gb) QRAM="$2"; shift ;;
    --takeover) OLD="$2"; shift ;;
    *) echo "unknown option $1"; exit 1 ;;
  esac; shift
done
case "$DIR" in /*) ;; *) echo "--dir must be an absolute path"; exit 1 ;; esac
DIR="${DIR%/}"
[ -n "$PROJ" ] || PROJ="$(dirname "$SRC")"
getent group "$GROUP" >/dev/null || { echo "no group $GROUP"; exit 1; }
CG=/sys/fs/cgroup/jobq.slice/jobq.service
PY="/usr/bin/python3 -I -B"

# The code that is about to run as root: refuse it if anyone but its owner could have changed it.
for f in "$SRC" "$SRC/jobq.py" "$SRC/systemd" "$SRC/systemd/install.sh"; do
  if [ -L "$f" ] || [ -n "$(find "$f" -maxdepth 0 -perm /022)" ]; then
    echo "refusing: $f is a link or writable by other accounts"; exit 1
  fi
done
# Every folder above DIR: owned by root, and not writable by others unless sticky (like /tmp or /media), so nobody can
# move DIR away and put their own in its place.
a="$(dirname "$DIR")"
while :; do
  if [ -L "$a" ] || [ "$(stat -c %u "$a")" != 0 ] || { [ -n "$(find "$a" -maxdepth 0 -perm /022)" ] && [ -z "$(find "$a" -maxdepth 0 -perm -1000)" ]; }; then
    echo "refusing: $a must be a root-owned folder that others can't write (or sticky)"; exit 1
  fi
  [ "$a" = / ] && break
  a="$(dirname "$a")"
done
# DIR itself: a real folder owned by root that only root can write.
if [ -e "$DIR" ] || [ -L "$DIR" ]; then
  if [ -L "$DIR" ] || [ ! -d "$DIR" ] || [ "$(stat -c %u "$DIR")" != 0 ] || [ -n "$(find "$DIR" -maxdepth 0 -perm /022)" ]; then
    echo "refusing: $DIR exists but is not a root-owned folder that only root can write; move it away first"; exit 1
  fi
else
  mkdir -m 755 "$DIR"
fi

# A switch from an older per-user jobq: check before changing anything that every running job can be taken over.
if [ -n "$OLD" ]; then
  OLD="$(cd "$OLD" && pwd -P)"
  install -o root -g root -m 755 "$SRC/jobq.py" "$DIR/.jobq.py.new"
  $PY "$DIR/.jobq.py.new" takeover --from "$OLD" --cgroup "$CG" --check \
    || { echo "stopped: not every running job can be taken over (the old queue is untouched)"; rm -f "$DIR/.jobq.py.new"; exit 1; }
  rm -f "$DIR/.jobq.py.new"
fi

# program, guides and settings (root-owned)
install -o root -g root -m 755 "$SRC/jobq.py" "$DIR/.jobq.py.new"
mv -f "$DIR/.jobq.py.new" "$DIR/jobq.py"
install -o root -g root -m 644 -t "$DIR" "$SRC/README.md" "$SRC/AGENTS.md" "$SRC/LICENSE"
$PY -c 'import json, sys; print(json.dumps({"projects_root": sys.argv[1]}))' "$PROJ" > "$DIR/.jobq.conf.new"
chmod 644 "$DIR/.jobq.conf.new"; mv -f "$DIR/.jobq.conf.new" "$DIR/jobq.conf"
# queue state: members of GROUP may put job files in pending/ (sticky: nobody can remove or replace another's file);
# running/, done/ and logs/ are written by the daemon only
install -d -o root -g "$GROUP" -m 1770 "$DIR/pending"
chown root:"$GROUP" "$DIR/pending"; chmod 1770 "$DIR/pending"
for d in running done logs; do
  install -d -o root -g root -m 755 "$DIR/$d"; chown root:root "$DIR/$d"; chmod 755 "$DIR/$d"
done
# no ACLs in the queue folder: a default ACL inherited from its parent (e.g. group users on /media) would let others
# read job records and logs
if command -v setfacl >/dev/null; then setfacl -R -b "$DIR"; else echo "warning: setfacl missing, ACLs not checked"; fi
ln -sfn "$DIR/jobq.py" /usr/local/bin/jobq

if [ ! -f /etc/systemd/system/jobq.slice ] || [ -n "$QRAM" ]; then
  [ -n "$QRAM" ] || QRAM=$(( $(awk '/MemTotal/ {print int($2 / 1048576)}' /proc/meminfo) - 5 ))
  cat > /etc/systemd/system/jobq.slice <<UNIT
[Unit]
Description=jobq: shared job queue

[Slice]
MemorySwapMax=infinity
# all queue jobs together: beyond this RAM they page to swap instead of pushing other users out of memory
MemoryMax=${QRAM}G
# lowest CPU and I/O weight: other users' work and interactive sessions always win, idle cores go to the queue
CPUWeight=1
IOWeight=1
UNIT
fi

NEW="$(mktemp)"
cat > "$NEW" <<UNIT
[Unit]
Description=jobq daemon ($DIR)
RequiresMountsFor=$DIR
StartLimitIntervalSec=0

[Service]
# runs as root and starts each job under the account that submitted it
Slice=jobq.slice
# the daemon gives each job its own child cgroup (RAM cap, swap allowed, freezer)
Delegate=yes
# the daemon itself sits in <unit>/daemon, so a restart can enter the unit while job cgroups exist
DelegateSubgroup=daemon
# restarting or stopping the daemon leaves running jobs alone; the next daemon adopts them
KillMode=process
UMask=0022
ExecStart=/usr/bin/python3 -I -B $DIR/jobq.py daemon
Restart=always
RestartSec=30

[Install]
WantedBy=multi-user.target
UNIT
CHANGED=0
cmp -s "$NEW" /etc/systemd/system/jobq.service || CHANGED=1

if [ -n "$OLD" ]; then
  # stop the old daemon (KillMode=process: only the daemon process; its jobs keep running)
  systemctl stop jobq.service
  # the job cgroups were delegated to the old daemon's account: from now on only root may change them
  if [ -d "$CG" ]; then chown -R root:root "$CG"; fi
  $PY "$DIR/jobq.py" takeover --from "$OLD" --cgroup "$CG"
fi
install -o root -g root -m 644 "$NEW" /etc/systemd/system/jobq.service
rm -f "$NEW"
if [ "$EXCL" = 1 ]; then
  systemctl set-property system.slice MemorySwapMax=0
  systemctl set-property user.slice MemorySwapMax=0
fi
systemctl daemon-reload
systemctl enable jobq.service
if [ "$CHANGED" = 1 ] || [ -n "$OLD" ] || ! systemctl is-active -q jobq.service; then
  systemctl restart jobq.service
else
  touch "$DIR/RELOAD"      # same unit: the daemon re-executes itself with the new program within 30 s
fi
sleep 3
systemctl --no-pager status jobq.service | head -8
for s in system.slice user.slice jobq.slice; do echo "$s swap.max $(cat /sys/fs/cgroup/$s/memory.swap.max 2>/dev/null)"; done
echo "queue folder: $DIR   (jobq -> $(readlink /usr/local/bin/jobq))"
