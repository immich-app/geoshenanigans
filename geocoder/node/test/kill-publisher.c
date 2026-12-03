// Kill the publisher at its generations-directory fsync, before it writes current.
#define _GNU_SOURCE
#include <dlfcn.h>
#include <signal.h>
#include <stdlib.h>
#include <sys/stat.h>
#include <unistd.h>

int fsync(int fd) {
    int (*sync_file)(int) = dlsym(RTLD_NEXT, "fsync");
    int rc = sync_file(fd);
    const char *path = getenv("GEOCODER_KILL_AFTER_RENAME");
    struct stat expected, actual;
    if (rc == 0 && path && stat(path, &expected) == 0 && fstat(fd, &actual) == 0 &&
        expected.st_dev == actual.st_dev && expected.st_ino == actual.st_ino)
        kill(getpid(), SIGKILL);
    return rc;
}
