/* GC settings made by the first FiberSpawn (v0.6.2): free space divisor
 * 6 unless GC_FREE_SPACE_DIVISOR is set, AMASYNC_GC_FREE_SPACE_DIVISOR
 * overrides it (0 = leave libgc's value), floor of 2 MiB between two
 * collections. Each case runs in a child process started with its own
 * environment, since libgc reads GC_FREE_SPACE_DIVISOR at startup.
 * Mapped stacks only (the settings live in the same hook). */
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>
#include <string.h>
#include "Amalgame_Async.h"
#include <stdio.h>

static void* noop_fn(void* env, void* arg) { (void) env; (void) arg; return NULL; }

/* Child: spawn one fiber, then compare the divisor with argv[1]. */
static int child(const char* want) {
    GC_INIT();
    GC_word before = GC_get_free_space_divisor();
    Amalgame_Async_FiberSpawn(AmalgameClosure_new((void*) noop_fn, NULL), 0);
    Amalgame_Async_SchedulerRun();
    GC_word got = GC_get_free_space_divisor();
    size_t floor = GC_get_min_bytes_allocd();
    if (strcmp(want, "default") == 0) return got == before ? 0 : 1;
    if ((unsigned long) got != strtoul(want, NULL, 10)) {
        fprintf(stderr, "divisor %lu, want %s\n", (unsigned long) got, want);
        return 1;
    }
    return floor >= ((size_t) 2 << 20) ? 0 : 2;
}

static int run_case(const char* self, const char* gc_env, const char* am_env, const char* want) {
    pid_t pid = fork();
    if (pid == 0) {
        unsetenv("GC_FREE_SPACE_DIVISOR");
        unsetenv("AMASYNC_GC_FREE_SPACE_DIVISOR");
        if (gc_env) setenv("GC_FREE_SPACE_DIVISOR", gc_env, 1);
        if (am_env) setenv("AMASYNC_GC_FREE_SPACE_DIVISOR", am_env, 1);
        execl(self, self, want, (char*) NULL);
        _exit(3);
    }
    int st = 0;
    waitpid(pid, &st, 0);
    return WIFEXITED(st) ? WEXITSTATUS(st) : 4;
}

int main(int argc, char** argv) {
#if AMASYNC_MMAP_STACKS
    if (!GC_set_free_space_divisor || !GC_get_min_bytes_allocd) {
        printf("skip: libgc without GC_set_free_space_divisor / GC_set_min_bytes_allocd\n");
        return 77;
    }
    if (argc > 1) return child(argv[1]);
    int a = run_case(argv[0], NULL, NULL, "6");       /* package default */
    int b = run_case(argv[0], "4", NULL, "4");        /* libgc's variable wins */
    int c = run_case(argv[0], NULL, "10", "10");      /* package override */
    int d = run_case(argv[0], NULL, "0", "default");  /* 0 = leave it alone */
    printf("default=%d gc_env=%d override=%d off=%d\n", a, b, c, d);
    return (a | b | c | d) ? 1 : 0;
#else
    (void) argc; (void) argv;
    printf("skip: no mapped stacks on this target\n");
    return 77;
#endif
}
