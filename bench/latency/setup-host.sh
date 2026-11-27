#!/usr/bin/env bash
# Prepares a dedicated Linux host for the latency benchmark (PLAN.md §3).
#
#   sudo ./setup-host.sh [options]      install and configure, then reboot
#   ./setup-host.sh --check             report the host's state (no root needed)
#   ./setup-host.sh --dry-run           print what would be done (no root needed)
#   sudo ./setup-host.sh --uninstall    remove what this script configured
#
# What it does, on Debian or Ubuntu (apt):
#
# 1. Installs Docker, git, Python 3, a C toolchain, protoc and rustup with the
#    repo's pinned Rust toolchain, and adds the benchmark user to the docker group.
# 2. Splits the CPUs the same way run.py does (`allocate` in run.py): the first
#    physical core and every core past the benchmark's go to the OS; cores 1 to N
#    are the benchmark's, both SMT threads of each. N is `--bench-cores`, 6 by
#    default: run.py's default split (proxy 1, backend 2, client 3). A larger
#    split needs as many cores as run.py's --proxy-cores, --backend-cores and
#    --client-cores add up to: `--bench-cores 13` for 4 Sōzu workers, a 3-thread
#    backend and 6 oha threads (README.md). run.py refuses a split that does not
#    fit (it reads `rcu_nocbs=` back from the kernel command line); running this
#    script again with another N rewrites the settings and the kernel parameters.
# 3. Keeps other work off the benchmark CPUs with cgroup cpusets, not isolcpus:
#    - init.scope, system.slice and user.slice (dockerd, sshd, every login) may
#      only use the OS CPUs;
#    - the benchmark runs in bench.slice, which may use every CPU: Docker puts its
#      containers there (`cgroup-parent`), and `bench-run <command>` starts a
#      command there (run.py and the backend it spawns);
#    - kernel parameters keep device interrupts (`irqaffinity=`) and RCU callbacks
#      (`rcu_nocbs=`) off the benchmark CPUs, irqbalance is disabled so it cannot
#      move interrupts back, and a boot unit moves unbound workqueues off them.
#    isolcpus is not used: an isolated CPU gets no load balancing, so a process
#    allowed on several isolated CPUs (oha's runtime threads on the client's 3
#    CPUs, the backend's 2 threads, a proxy's workers) keeps its threads where
#    they first land, possibly all on one CPU. nohz_full is not used either: it
#    adds work to every system call, and this benchmark makes millions of them.
# 4. Sets the CPU governor to `performance` and turns boost off on every boot
#    (run.py refuses to start otherwise), and optionally disables the idle states
#    deeper than a given exit latency on the benchmark CPUs.
#
# Changes take full effect after a reboot (kernel parameters). The script is
# idempotent: running it again rewrites the same files.

set -euo pipefail

TOOLCHAIN="1.93.1"          # keep in step with the repo's rust-toolchain file
BENCH_CORES=6               # proxy 1 + backend 2 + client 3 (PLAN.md §3); --bench-cores

PREFIX="bench-latency"
SLICE="bench.slice"
# "zz-" sorts after every numbered drop-in: a provider's file may reset the
# command line (Cherry Servers' 99-cherry.cfg sets GRUB_CMDLINE_LINUX_DEFAULT=).
GRUB_DROPIN="/etc/default/grub.d/zz-${PREFIX}.cfg"
GRUB_CFG="/boot/grub/grub.cfg"
BOOT_UNIT="/etc/systemd/system/${PREFIX}-cpu.service"
BOOT_SCRIPT="/usr/local/sbin/${PREFIX}-cpu"
WRAPPER="/usr/local/bin/bench-run"
DAEMON_JSON="/etc/docker/daemon.json"

MODE="apply"
BENCH_USER="${SUDO_USER:-root}"
MAX_CSTATE_LATENCY_US=""
REBOOT=0
INSTALL_PACKAGES=1

usage() {
  sed -n '2,8p' "$0" | sed 's/^# \{0,1\}//'
  cat <<'EOF'

Options:
  --bench-cores N             physical cores 1 to N for the benchmark (default: 6, run.py's
                              default split); at least run.py's --proxy-cores + --backend-cores
                              + --client-cores
  --user NAME                 user who runs the benchmark (default: the sudo caller, else root)
  --toolchain VERSION         Rust toolchain to install (default: 1.93.1)
  --max-cstate-latency US     disable idle states with an exit latency above US microseconds
                              on the benchmark CPUs (default: leave idle states alone)
  --no-packages               skip package, Docker and Rust installation
  --reboot                    reboot at the end
  --check | --dry-run | --uninstall
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --bench-cores) BENCH_CORES="${2-}"; shift $(( $# > 1 ? 2 : 1 )) ;;
    --user) BENCH_USER="$2"; shift 2 ;;
    --toolchain) TOOLCHAIN="$2"; shift 2 ;;
    --max-cstate-latency) MAX_CSTATE_LATENCY_US="$2"; shift 2 ;;
    --no-packages) INSTALL_PACKAGES=0; shift ;;
    --reboot) REBOOT=1; shift ;;
    --check) MODE="check"; shift ;;
    --dry-run) MODE="dry-run"; shift ;;
    --uninstall) MODE="uninstall"; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "setup-host.sh: unknown option $1" >&2; usage >&2; exit 2 ;;
  esac
done

if [[ -n "$MAX_CSTATE_LATENCY_US" && ! "$MAX_CSTATE_LATENCY_US" =~ ^[0-9]+$ ]]; then
  echo "setup-host.sh: --max-cstate-latency takes a whole number of microseconds" >&2
  exit 2
fi
if [[ ! "$BENCH_CORES" =~ ^[1-9][0-9]*$ ]]; then
  echo "setup-host.sh: --bench-cores takes a whole number of cores, at least 1" >&2
  exit 2
fi
MIN_CORES=$((BENCH_CORES + 1))  # the OS keeps core 0

log() { printf '==> %s\n' "$*"; }
die() { printf 'setup-host.sh: %s\n' "$*" >&2; exit 1; }

# In dry-run mode, print instead of doing.
run() {
  if [[ "$MODE" == "dry-run" ]]; then printf '    $ %s\n' "$*"; else "$@"; fi
}

# write_file PATH MODE: content from stdin.
write_file() {
  local path="$1" mode="$2" content
  content="$(cat)"
  if [[ "$MODE" == "dry-run" ]]; then
    printf '    write %s (mode %s):\n' "$path" "$mode"
    printf '%s\n' "$content" | sed 's/^/      | /'
    return
  fi
  install -d -m 0755 "$(dirname "$path")"
  printf '%s\n' "$content" > "$path.tmp"
  chmod "$mode" "$path.tmp"
  mv "$path.tmp" "$path"
}

# --------------------------------------------------------------------------
# CPU split, the same rule as `allocate` in run.py: physical cores keyed by
# (socket, core), ordered by their lowest CPU number; core 0 and the cores
# past the first BENCH_CORES + 1 go to the OS, cores 1 to BENCH_CORES to the
# benchmark.

compress_list() {  # "0 1 2 5 7 8" -> "0-2,5,7-8"
  tr ' ' '\n' | sort -n | awk '
    NF { if (start == "") { start = prev = $1; next }
         if ($1 == prev + 1) { prev = $1; next }
         out = out (out ? "," : "") (start == prev ? start : start "-" prev); start = prev = $1 }
    END { if (start != "") out = out (out ? "," : "") (start == prev ? start : start "-" prev); print out }'
}

split_cpus() {
  local layout
  layout="$(LC_ALL=C lscpu -p=CPU,CORE,SOCKET | grep -v '^#')" || die "lscpu failed"
  # One line per core: "<lowest cpu> <cpu> <cpu>...", ordered by lowest cpu.
  local cores
  cores="$(awk -F, '{ key = $3 ":" $2; cpus[key] = cpus[key] " " $1
                      if (!(key in low) || $1 < low[key]) low[key] = $1 }
                    END { for (k in low) print low[k] cpus[k] }' <<<"$layout" | sort -n)"
  local count
  count="$(wc -l <<<"$cores")"
  (( count >= MIN_CORES )) || die "need at least $MIN_CORES physical cores, found $count"
  BENCH_CPUS="$(awk -v n="$BENCH_CORES" 'NR >= 2 && NR <= n + 1 { $1 = ""; print }' <<<"$cores" | xargs | compress_list)"
  OS_CPUS="$(awk -v n="$BENCH_CORES" 'NR == 1 || NR > n + 1 { $1 = ""; print }' <<<"$cores" | xargs | compress_list)"
  ALL_CPUS="$(cut -d, -f1 <<<"$layout" | xargs | compress_list)"
  CORE_COUNT="$count"
}

# --------------------------------------------------------------------------
# --check

check() {
  split_cpus
  echo "cores: $CORE_COUNT physical; with --bench-cores $BENCH_CORES, benchmark CPUs $BENCH_CPUS, OS CPUs $OS_CPUS"
  echo "kernel: $(uname -r)"
  echo "cmdline: $(cat /proc/cmdline)"
  local gov
  gov="$(cat /sys/devices/system/cpu/cpu*/cpufreq/scaling_governor 2>/dev/null | sort | uniq -c | xargs || true)"
  echo "governor: ${gov:-unknown}"
  local boost="unknown"
  if [[ -r /sys/devices/system/cpu/cpufreq/boost ]]; then
    boost="boost=$(cat /sys/devices/system/cpu/cpufreq/boost)"
  elif [[ -r /sys/devices/system/cpu/intel_pstate/no_turbo ]]; then
    boost="intel no_turbo=$(cat /sys/devices/system/cpu/intel_pstate/no_turbo)"
  fi
  echo "boost: $boost (run.py wants boost=0, or no_turbo=1)"
  local unit
  for unit in init.scope system.slice user.slice "$SLICE"; do
    echo "$unit AllowedCPUs=$(systemctl show -p AllowedCPUs --value "$unit" 2>/dev/null || echo '?')"
  done
  if command -v docker >/dev/null; then
    echo "docker: $(docker info --format 'cgroup {{.CgroupVersion}}, driver {{.CgroupDriver}}' 2>/dev/null || echo 'not reachable')"
  else
    echo "docker: not installed"
  fi
  [[ -r "$DAEMON_JSON" ]] && echo "daemon.json: $(tr -d '\n ' < "$DAEMON_JSON")"
  echo "workqueue cpumask: $(cat /sys/devices/virtual/workqueue/cpumask 2>/dev/null || echo '?')"
  # Interrupts whose effective affinity reaches a benchmark CPU.
  local bench_set irq eff hits=0
  bench_set=" $(expand_list "$BENCH_CPUS") "
  for irq in /proc/irq/[0-9]*; do
    eff="$(cat "$irq/effective_affinity_list" 2>/dev/null || true)"
    [[ -n "$eff" ]] || continue
    for c in $(expand_list "$eff"); do
      if [[ "$bench_set" == *" $c "* ]]; then hits=$((hits + 1)); break; fi
    done
  done
  echo "interrupts landing on benchmark CPUs: $hits (per-CPU timer and IPI interrupts are not listed here)"
  local svc states=()
  for svc in irqbalance tuned power-profiles-daemon auto-cpufreq ondemand; do
    states+=("$svc=$(systemctl is-active "$svc" 2>/dev/null || true)")
  done
  echo "services: ${states[*]}"
  # Kernel threads allowed on a benchmark CPU other than the per-CPU ones.
  local pid flags allowed roaming=0
  for pid in /proc/[0-9]*; do
    flags="$(cut -d' ' -f9 "$pid/stat" 2>/dev/null)" || continue
    [[ -n "$flags" ]] && (( flags & 0x00200000 )) || continue
    allowed="$(awk '/^Cpus_allowed_list/ {print $2}' "$pid/status" 2>/dev/null)"
    [[ "$allowed" == *[-,]* ]] || continue  # a single CPU: a per-CPU thread
    for c in $(expand_list "$allowed"); do
      if [[ "$bench_set" == *" $c "* ]]; then roaming=$((roaming + 1)); break; fi
    done
  done
  echo "unbound kernel threads allowed on benchmark CPUs: $roaming"
  echo "PID 1 allowed CPUs: $(awk '/^Cpus_allowed_list/ {print $2}' /proc/1/status)"
}

expand_list() {  # "0-2,5" -> "0 1 2 5"
  local part out=()
  IFS=',' read -ra parts <<<"$1"
  for part in "${parts[@]}"; do
    if [[ "$part" == *-* ]]; then out+=($(seq "${part%-*}" "${part#*-}")); else out+=("$part"); fi
  done
  echo "${out[@]}"
}

cpumask_hex() {  # "0,7-8,15" -> the comma-separated 32-bit hex groups sysfs expects
  python3 -I -c '
import sys
cpus = set()
for part in sys.argv[1].split(","):
    a, _, b = part.partition("-")
    cpus.update(range(int(a), int(b or a) + 1))
mask = sum(1 << c for c in cpus)
groups = []
while True:
    groups.append("%08x" % (mask & 0xFFFFFFFF))
    mask >>= 32
    if not mask:
        break
print(",".join(reversed(groups)))' "$1"
}

# --------------------------------------------------------------------------
# --uninstall

uninstall() {
  [[ $EUID -eq 0 ]] || die "--uninstall needs root"
  log "reverting the CPU restrictions; removing the boot unit, the wrapper and the GRUB drop-in"
  systemctl disable --now "${PREFIX}-cpu.service" 2>/dev/null || true
  rm -f "$BOOT_UNIT" "$BOOT_SCRIPT" "$WRAPPER" "/etc/systemd/system/$SLICE" "$GRUB_DROPIN"
  local unit
  for unit in init.scope system.slice user.slice; do
    systemctl revert "$unit" 2>/dev/null || true
  done
  systemctl daemon-reload
  if [[ -r "$DAEMON_JSON" ]]; then
    python3 -I - "$DAEMON_JSON" <<'EOF'
import json, sys
path = sys.argv[1]
with open(path) as f:
    data = json.load(f)
if data.get("cgroup-parent") == "bench.slice":
    del data["cgroup-parent"]
with open(path, "w") as f:
    json.dump(data, f, indent=2)
    f.write("\n")
EOF
    systemctl restart docker 2>/dev/null || true
  fi
  command -v update-grub >/dev/null && update-grub
  log "irqbalance and any tuner this script disabled (tuned, power-profiles-daemon, auto-cpufreq, ondemand)"
  log "were left disabled; re-enable them with: systemctl enable --now <name>"
  systemctl set-property --runtime init.scope AllowedCPUs= 2>/dev/null || true
  log "governor and boost go back to the distribution's defaults on the next reboot"
}

# --------------------------------------------------------------------------
# apply / dry-run

install_packages() {
  log "installing packages"
  command -v apt-get >/dev/null || die "only apt-based hosts (Debian, Ubuntu) are supported"
  run env DEBIAN_FRONTEND=noninteractive apt-get update -q
  run env DEBIAN_FRONTEND=noninteractive apt-get install -y -q \
    ca-certificates curl git python3 build-essential pkg-config cmake protobuf-compiler docker.io
  run systemctl enable --now docker

  if [[ "$BENCH_USER" != "root" ]]; then
    id "$BENCH_USER" >/dev/null 2>&1 || die "user $BENCH_USER does not exist"
    log "adding $BENCH_USER to the docker group"
    run usermod -aG docker "$BENCH_USER"
  fi

  log "installing rustup and Rust $TOOLCHAIN for $BENCH_USER"
  local as_user=()
  [[ "$BENCH_USER" != "root" ]] && as_user=(sudo -u "$BENCH_USER" -H)
  # rustup from apt where the distribution packages it (Ubuntu 24.04+, Debian 13+),
  # otherwise the official installer.
  if apt-cache show rustup >/dev/null 2>&1; then
    run env DEBIAN_FRONTEND=noninteractive apt-get install -y -q rustup
    run "${as_user[@]}" rustup toolchain install "$TOOLCHAIN" --profile minimal
  else
    run "${as_user[@]}" sh -c "curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs \
      | sh -s -- -y --profile minimal --default-toolchain $TOOLCHAIN"
  fi
}

configure_cpusets() {
  log "restricting init.scope, system.slice and user.slice to the OS CPUs ($OS_CPUS)"
  # set-property applies now and persists it (under /etc/systemd/system.control),
  # the documented way for init.scope too; `systemctl revert` undoes it.
  local unit
  for unit in init.scope system.slice user.slice; do
    run systemctl set-property "$unit" "AllowedCPUs=$OS_CPUS"
  done

  log "creating $SLICE, allowed every CPU ($ALL_CPUS)"
  write_file "/etc/systemd/system/$SLICE" 0644 <<EOF
# Written by bench/latency/setup-host.sh. The benchmark runs here: Docker's
# containers (cgroup-parent in $DAEMON_JSON) and whatever bench-run starts.
[Unit]
Description=Latency benchmark (bench/latency)

[Slice]
AllowedCPUs=$ALL_CPUS
EOF

  log "installing $WRAPPER"
  write_file "$WRAPPER" 0755 <<EOF
#!/bin/sh
# Written by bench/latency/setup-host.sh: runs a command in $SLICE, the only
# cgroup allowed on the benchmark CPUs, as the calling user.
#   bench-run python3 -I run.py --rate 50000
if [ "\$(id -u)" -eq 0 ]; then
  exec systemd-run --quiet --scope --slice=$SLICE --same-dir -- "\$@"
fi
exec sudo --preserve-env=PATH,HOME,CARGO_HOME,RUSTUP_HOME \\
  systemd-run --quiet --scope --slice=$SLICE --same-dir \\
  --uid="\$(id -u)" --gid="\$(id -g)" -- "\$@"
EOF

  log "pointing Docker's containers at $SLICE"
  if [[ "$MODE" == "dry-run" ]]; then
    printf '    merge {"cgroup-parent": "%s", "exec-opts": ["native.cgroupdriver=systemd"]} into %s\n' "$SLICE" "$DAEMON_JSON"
  else
    install -d -m 0755 "$(dirname "$DAEMON_JSON")"
    python3 -I - "$DAEMON_JSON" "$SLICE" <<'EOF'
import json, os, sys
path, slice_ = sys.argv[1], sys.argv[2]
data = {}
if os.path.exists(path) and os.path.getsize(path):
    with open(path) as f:
        data = json.load(f)
data["cgroup-parent"] = slice_
opts = [o for o in data.get("exec-opts", []) if not o.startswith("native.cgroupdriver=")]
data["exec-opts"] = opts + ["native.cgroupdriver=systemd"]
with open(path + ".tmp", "w") as f:
    json.dump(data, f, indent=2)
    f.write("\n")
os.replace(path + ".tmp", path)
EOF
  fi
}

configure_boot() {
  local wq_mask
  wq_mask="$(cpumask_hex "$OS_CPUS")"
  log "installing the boot unit: governor, boost, workqueues${MAX_CSTATE_LATENCY_US:+, idle states over ${MAX_CSTATE_LATENCY_US} us}"
  write_file "$BOOT_SCRIPT" 0755 <<EOF
#!/bin/sh
# Written by bench/latency/setup-host.sh; run at boot by ${PREFIX}-cpu.service.
# Governor 'performance' and boost off on every CPU (run.py refuses otherwise);
# PID 1, unbound kernel threads and unbound workqueues on the OS CPUs
# ($OS_CPUS) only.
OS_CPUS="$OS_CPUS"
# systemd does not persist set-property for init.scope, so apply it every boot.
systemctl set-property --runtime init.scope AllowedCPUs="\$OS_CPUS"
# Unbound kernel threads (kswapd, khugepaged, kcompactd...): kthreadd first, since
# the threads it creates later inherit its affinity. Per-CPU threads refuse.
for pid in 2 \$(ls /proc | grep -E '^[0-9]+\$'); do
  [ -r /proc/\$pid/stat ] || continue
  flags=\$(cut -d' ' -f9 /proc/\$pid/stat 2>/dev/null) || continue
  [ \$(( flags & 0x00200000 )) -ne 0 ] || continue  # PF_KTHREAD
  # Only threads allowed on several CPUs: never move a per-CPU thread off its CPU.
  allowed=\$(awk '/^Cpus_allowed_list/ {print \$2}' /proc/\$pid/status 2>/dev/null)
  case "\$allowed" in *-*|*,*) ;; *) continue ;; esac
  taskset -pc "\$OS_CPUS" \$pid >/dev/null 2>&1 || true
done
for g in /sys/devices/system/cpu/cpu*/cpufreq/scaling_governor; do
  echo performance > "\$g"
done
# amd-pstate-epp fixes the preference itself under 'performance' and refuses the
# write (EBUSY/EIO); other drivers take it.
for e in /sys/devices/system/cpu/cpu*/cpufreq/energy_performance_preference; do
  { [ -w "\$e" ] && echo performance > "\$e"; } 2>/dev/null
done
[ -w /sys/devices/system/cpu/cpufreq/boost ] && echo 0 > /sys/devices/system/cpu/cpufreq/boost
for b in /sys/devices/system/cpu/cpufreq/policy*/boost; do
  [ -w "\$b" ] && echo 0 > "\$b"
done
[ -w /sys/devices/system/cpu/intel_pstate/no_turbo ] && echo 1 > /sys/devices/system/cpu/intel_pstate/no_turbo
[ -w /sys/devices/virtual/workqueue/cpumask ] && echo $wq_mask > /sys/devices/virtual/workqueue/cpumask
MAX_LATENCY="$MAX_CSTATE_LATENCY_US"
if [ -n "\$MAX_LATENCY" ]; then
  for cpu in $(expand_list "$BENCH_CPUS"); do
    for state in /sys/devices/system/cpu/cpu\$cpu/cpuidle/state*; do
      [ -r "\$state/latency" ] || continue
      if [ "\$(cat "\$state/latency")" -gt "\$MAX_LATENCY" ]; then echo 1 > "\$state/disable"; fi
    done
  done
fi
exit 0
EOF
  write_file "$BOOT_UNIT" 0644 <<EOF
# Written by bench/latency/setup-host.sh.
[Unit]
Description=Latency benchmark CPU settings (bench/latency)
After=sysinit.target tuned.service power-profiles-daemon.service auto-cpufreq.service

[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=$BOOT_SCRIPT

[Install]
WantedBy=multi-user.target
EOF

  log "kernel parameters: irqaffinity=$OS_CPUS rcu_nocbs=$BENCH_CPUS"
  if [[ -d /etc/default/grub.d ]] || command -v update-grub >/dev/null; then
    # The drop-in is rewritten whole, never appended to, and its line extends the
    # distribution's own GRUB_CMDLINE_LINUX_DEFAULT: a run with another
    # --bench-cores replaces the parameters of the previous one.
    write_file "$GRUB_DROPIN" 0644 <<EOF
# Written by bench/latency/setup-host.sh (--bench-cores $BENCH_CORES): device
# interrupts on the OS CPUs, RCU callbacks off the benchmark CPUs.
GRUB_CMDLINE_LINUX_DEFAULT="\$GRUB_CMDLINE_LINUX_DEFAULT irqaffinity=$OS_CPUS rcu_nocbs=$BENCH_CPUS"
EOF
    run update-grub
    if [[ "$MODE" == "apply" ]]; then
      # Whole parameters: rcu_nocbs=1-6 must not match a stale rcu_nocbs=1-6,17-22.
      grep -Eq -- "[[:space:]]irqaffinity=$OS_CPUS rcu_nocbs=$BENCH_CPUS([[:space:]]|\$)" "$GRUB_CFG" \
        || die "the kernel parameters are not in $GRUB_CFG: another GRUB drop-in or setting overrides $GRUB_DROPIN"
    fi
  else
    log "no GRUB found: add 'irqaffinity=$OS_CPUS rcu_nocbs=$BENCH_CPUS' to the kernel command line by hand"
  fi

  # irqbalance would move interrupts back onto the benchmark CPUs; the others set
  # the governor or the energy preference themselves after the boot unit has run
  # (tuned, installed by some providers, resets the governor to powersave).
  local svc
  for svc in irqbalance tuned power-profiles-daemon auto-cpufreq ondemand; do
    if [[ "$(systemctl is-enabled "$svc.service" 2>/dev/null || true)" =~ ^(enabled|static|alias)$ ]] \
        || systemctl is-active --quiet "$svc.service" 2>/dev/null; then
      log "disabling $svc, which would undo part of this setup"
      run systemctl disable --now "$svc.service"
    fi
  done
}

apply() {
  if [[ "$MODE" == "apply" && $EUID -ne 0 ]]; then die "run it as root (sudo), or with --dry-run or --check"; fi
  [[ -d /sys/fs/cgroup/system.slice || "$MODE" == "dry-run" ]] || die "needs cgroup v2 with systemd"
  split_cpus
  log "$CORE_COUNT physical cores: benchmark CPUs $BENCH_CPUS (cores 1-$BENCH_CORES: proxy, backend, client), OS CPUs $OS_CPUS"

  (( INSTALL_PACKAGES )) && install_packages
  configure_cpusets
  configure_boot

  run systemctl daemon-reload
  run systemctl enable "${PREFIX}-cpu.service"
  run systemctl restart "${PREFIX}-cpu.service"
  if command -v docker >/dev/null || [[ "$MODE" == "dry-run" ]]; then run systemctl restart docker; fi

  cat <<EOF

Done. Kernel parameters need a reboot; the cpusets, governor and boost apply now
and on every boot. After the reboot:

  ./setup-host.sh --check                       # verify
  cd <repo>/bench/latency
  bench-run python3 -I run.py --rate 50000      # run.py and its backend in $SLICE

run.py's --proxy-cores, --backend-cores and --client-cores must add up to at most
$BENCH_CORES (--bench-cores); it refuses a split outside the isolated CPUs.

Containers go to $SLICE on their own. Anything started outside bench-run stays on
the OS CPUs ($OS_CPUS), including run.py, whose backend then cannot be pinned.
EOF
  if (( REBOOT )); then run systemctl reboot; fi
}

case "$MODE" in
  check) check ;;
  uninstall) uninstall ;;
  apply|dry-run) apply ;;
esac
