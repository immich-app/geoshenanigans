// Inject EAGAIN after Node and the addon have finished starting.
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <pthread.h>
#include <stdlib.h>
#include <unistd.h>

int pthread_create(pthread_t *thread, const pthread_attr_t *attrs,
                   void *(*start)(void *), void *arg) {
    const char *armed = getenv("GEOCODER_REFUSE_THREAD");
    if (armed && access(armed, F_OK) == 0)
        return EAGAIN;
    int (*create)(pthread_t *, const pthread_attr_t *, void *(*)(void *), void *) =
        dlsym(RTLD_NEXT, "pthread_create");
    return create(thread, attrs, start, arg);
}
