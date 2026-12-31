/* Parked fibers do not hold 64 KiB of GC heap each (v0.6.0), and a
 * fiber can use more than 64 KiB of stack. Mapped stacks only. */
#include "Amalgame_Async.h"
#include <stdio.h>

#define NF 1000
static int woke = 0;
static size_t heap_parked = 0;

static void* park_fn(void* env, void* arg) {
    (void) env; (void) arg;
    Amalgame_Async_FiberSleep(20);
    woke++;
    return NULL;
}
static void* measure_fn(void* env, void* arg) {
    (void) env; (void) arg;
    Amalgame_Async_FiberSleep(5);           /* every park_fn is parked now */
    GC_gcollect();
    heap_parked = GC_get_heap_size();
    return NULL;
}
static int deep(int n) {                     /* ~1 KiB of stack per level */
    volatile char buf[1000];
    buf[0] = (char) n; buf[999] = (char) n;
    return n == 0 ? buf[0] : deep(n - 1) + (buf[999] != (char) n);
}
static int deep_ok = -1;
static void* deep_fn(void* env, void* arg) {
    (void) env; (void) arg;
    deep_ok = deep(150) == 0;                /* 150 KiB: more than the old 64 KiB */
    return NULL;
}

int main(void) {
    GC_INIT();
#if AMASYNC_MMAP_STACKS
    AmalgameClosure* p = AmalgameClosure_new((void*) park_fn, NULL);
    for (int i = 0; i < NF; i++) Amalgame_Async_FiberSpawn(p, 0);
    Amalgame_Async_FiberSpawn(AmalgameClosure_new((void*) measure_fn, NULL), 0);
    Amalgame_Async_SchedulerRun();
    Amalgame_Async_FiberSpawn(AmalgameClosure_new((void*) deep_fn, NULL), 0);
    Amalgame_Async_SchedulerRun();
    int live = 0;
    for (_amasync_stack_hdr* h = _amasync_stacks.live; h; h = h->next) live++;
    /* Old allocation: over 64 KiB of heap per parked fiber (62 MiB for
     * NF). Now the fiber struct stays: ~1 KiB, ~4.6 KiB on arm64 glibc
     * whose ucontext_t reserves 4 KiB for the SIMD registers. */
    printf("woke=%d heap_parked_kib=%lu deep_ok=%d live=%d pooled=%d mapped=%lld\n", woke,
           (unsigned long) (heap_parked / 1024), deep_ok, live, _amasync_stacks.pool_n,
           (long long) _amasync_stacks.mapped);
    return (woke == NF && heap_parked / NF < 16u * 1024 && deep_ok == 1 && live == 0
            && _amasync_stacks.mapped <= AMASYNC_STACK_POOL) ? 0 : 1;
#else
    printf("skip: no mapped stacks on this target\n");
    return 77;
#endif
}
