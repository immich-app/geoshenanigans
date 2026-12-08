"""Scratch space that the nightly's concurrent schedulers share on one volume.

Each holder (generate_patches.sh's jobs, the background device search measurements) records what its
running jobs may still write as "<pid> <KiB>" in <dir>/<holder>.claim. A job starts while, under an
exclusive lock on <dir>/lock, the volume's free space less the caller's reserve covers every live
holder's claim plus its own need. What a running job has written is both in its claim and gone from
the free space, so the rule errs on the safe side. A claim whose process has ended is ignored: a holder
killed mid-run leaves no room behind.
"""
import enum
import fcntl
import os

LOCK = "lock"
SUFFIX = ".claim"


class Admission(enum.Enum):
    FITS = "fits"
    # Another holder's jobs hold the room this job needs; it fits once they end.
    WAIT = "wait"
    # The job does not fit even if every other holder's jobs end.
    NEVER = "never"


def free_kib(path):
    stat = os.statvfs(path)
    return stat.f_bavail * stat.f_frsize // 1024


def live(pid):
    """Whether the process runs: one that ended and waits for its parent to reap it holds nothing."""
    try:
        with open(f"/proc/{pid}/stat") as f:
            return f.read().rsplit(")", 1)[1].split()[0] != "Z"
    except (OSError, IndexError):
        return False


class Ledger:
    """One holder's claims. Without a directory it counts this holder's claims alone."""

    def __init__(self, directory, holder, volume, reserve_kib=0, free=free_kib):
        self.directory = directory
        self.holder = holder
        self.volume = volume
        self.reserve_kib = reserve_kib
        self.free = free
        self.held_kib = 0
        if directory:
            os.makedirs(directory, exist_ok=True)

    def others_kib(self):
        total = 0
        for name in os.listdir(self.directory):
            if not name.endswith(SUFFIX) or name == self.holder + SUFFIX:
                continue
            try:
                with open(os.path.join(self.directory, name)) as f:
                    pid, kib = (int(field) for field in f.read().split())
            except (OSError, ValueError):
                continue
            if live(pid):
                total += kib
        return total

    def _write(self):
        path = os.path.join(self.directory, self.holder + SUFFIX)
        with open(path + ".part", "w") as f:
            f.write(f"{os.getpid()} {self.held_kib}\n")
        os.replace(path + ".part", path)

    def _locked(self, action):
        if not self.directory:
            return action(0)
        with open(os.path.join(self.directory, LOCK), "a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            return action(self.others_kib())

    def claim(self, need_kib):
        def attempt(others):
            room = self.free(self.volume) - self.reserve_kib - others
            if self.held_kib + need_kib <= room:
                self.held_kib += need_kib
                if self.directory:
                    self._write()
                return Admission.FITS
            if self.held_kib or others:
                return Admission.WAIT
            return Admission.NEVER
        return self._locked(attempt)

    def release(self, kib):
        def update(_):
            self.held_kib -= kib
            if self.directory:
                self._write()
        self._locked(update)

    def close(self):
        if self.directory:
            try:
                os.remove(os.path.join(self.directory, self.holder + SUFFIX))
            except FileNotFoundError:
                pass
