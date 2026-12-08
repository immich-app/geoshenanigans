"""Split the nightly CPU assignment between the device sorts and existing foreground jobs."""
import os
import subprocess
from pathlib import Path

DEVICE_CPU_DIVISOR = 4
# Keep the compressor's -T setting (and hence the published bytes) on small runners.
MIN_FOREGROUND_CPUS = 8


def partition(allowed, quota):
    cpus = sorted(allowed)[:quota]
    count = max(1, min(len(cpus) // DEVICE_CPU_DIVISOR, len(cpus) - MIN_FOREGROUND_CPUS))
    foreground = cpus[:-count] if len(cpus) > MIN_FOREGROUND_CPUS else cpus
    return foreground, cpus[-count:]


if __name__ == "__main__":
    quota = int(subprocess.check_output([Path(__file__).with_name("cpu_budget.sh")]))
    for_foreground, for_device = partition(os.sched_getaffinity(0), quota)
    print(",".join(map(str, for_foreground)), ",".join(map(str, for_device)))
