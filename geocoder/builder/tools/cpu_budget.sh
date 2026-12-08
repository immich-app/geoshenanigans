#!/usr/bin/env bash
# Usage: cpu_budget.sh [--search-masks]
#
# The CPUs the nightly's tools size their threads and jobs by: those this
# process may run on (nproc), or fewer under a CPU quota, the tightest from
# this process's cgroup up, as whole CPUs (quota / period, at least 1): cgroup
# v2's cpu.max ("<quota> <period>", not "max"), or on a host whose CPU
# controller is cgroup v1's, cpu.cfs_quota_us over cpu.cfs_period_us (a quota
# of -1 is none) under /sys/fs/cgroup/<its controllers>. The runner reports 88
# CPUs to a job whose quota is 64 (cpu.max 6400000 100000): threads sized by
# the 88 outnumber the CPUs the quota lets run, and are throttled. A cgroup's
# path is from its hierarchy's root, which the mount there may hold a subtree
# of alone (a container's without a cgroup namespace): it goes from the
# mount's root, the 4th field of the mount's /proc/self/mountinfo line.
#
# Env: CPU_BUDGET_ROOT, a dir that stands in for / (tests).
set -u

root=${CPU_BUDGET_ROOT:-}
budget=$(nproc)
# Each line of /proc/self/cgroup is "<id>:<controllers>:<path>": v2's has no
# controllers, its files under /sys/fs/cgroup.
while IFS=: read -r _ controllers at; do
  if [ -z "$controllers" ]; then dir=$root/sys/fs/cgroup
  elif [[ ",$controllers," == *,cpu,* ]]; then dir=$root/sys/fs/cgroup/$controllers
  else continue
  fi
  mount_root=$(awk -v at="${dir#"$root"}" '$5 == at {r = $4} END {print r}' "$root/proc/self/mountinfo" 2> /dev/null)
  if [ -n "$mount_root" ] && [ "$mount_root" != / ]; then
    case $at in "$mount_root" | "$mount_root"/*) at=${at#"$mount_root"} ;; esac
  fi
  at=${at%/}
  while :; do
    quota="" period=""
    if [ -z "$controllers" ]; then
      [ -r "$dir$at/cpu.max" ] && read -r quota period < "$dir$at/cpu.max"
    elif [ -r "$dir$at/cpu.cfs_quota_us" ] && [ -r "$dir$at/cpu.cfs_period_us" ]; then
      read -r quota < "$dir$at/cpu.cfs_quota_us"
      read -r period < "$dir$at/cpu.cfs_period_us"
    fi
    if [[ "$quota" =~ ^[0-9]+$ && "$period" =~ ^[1-9][0-9]*$ ]]; then
      cpus=$((quota / period))
      [ "$cpus" -ge 1 ] || cpus=1
      [ "$cpus" -lt "$budget" ] && budget=$cpus
    fi
    [ -z "$at" ] && break
    at=${at%/*}
  done
done < <(cat "$root/proc/self/cgroup" 2> /dev/null)
if [ "${1:-}" = --search-masks ]; then
  # taskset needs CPU IDs inside our affinity. Cap their count by the same quota as every job.
  exec python3 -I -c '
import os, sys
cpus = sorted(os.sched_getaffinity(0))[:int(sys.argv[1])]
# Keep the compressor thread setting, up to eight workers per file, so its bytes stay identical.
max_zstd_threads = 8
device_divisor = 4
count = max(1, min(len(cpus) // device_divisor, len(cpus) - max_zstd_threads))
foreground = cpus[:-count] if len(cpus) > max_zstd_threads else cpus
print(",".join(map(str, foreground)), ",".join(map(str, cpus[-count:])))
' "$budget"
fi
echo "$budget"
