/* A fiber that overflows its stack stops on the guard page (SIGSEGV)
 * instead of writing over the heap (v0.6.0). Mapped stacks only. */
#include <signal.h>
#include <sys/wait.h>
#include "Amalgame_Async.h"
#include <stdio.h>

static int deep(int n) {
    volatile char buf[1000];
    buf[0] = (char) n;
    return n == 0 ? buf[0] : deep(n - 1) + buf[0];
}
static void* boom_fn(void* env, void* arg) {
    (void) env; (void) arg;
    deep(100000);                              /* ~100 MiB: must hit the guard */
    return NULL;
}

int main(void) {
    GC_INIT();
#if AMASYNC_MMAP_STACKS
    fflush(stdout);
    pid_t pid = fork();
    if (pid == 0) {
        Amalgame_Async_FiberSpawn(AmalgameClosure_new((void*) boom_fn, NULL), 0);
        Amalgame_Async_SchedulerRun();
        _exit(0);                              /* not reached */
    }
    int st = 0;
    waitpid(pid, &st, 0);
    int segv = WIFSIGNALED(st) && (WTERMSIG(st) == SIGSEGV || WTERMSIG(st) == SIGBUS);
    printf("child %s\n", segv ? "stopped by SIGSEGV" : "did not fault");
    return segv ? 0 : 1;
#else
    printf("skip: no mapped stacks on this target\n");
    return 77;
#endif
}
