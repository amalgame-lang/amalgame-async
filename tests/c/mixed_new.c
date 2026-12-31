/* Old and new code in one program: fibers spawned here (mapped
 * stacks) run by the old scheduler, and fibers spawned by the old
 * code (GC stacks) run by this one. Every fiber completes, and the
 * mapped stacks the old scheduler did not hand back are released
 * once the GC has finalized their fibers. */
#include "Amalgame_Async.h"
#include <stdio.h>
extern void old_run(void);
extern AmalgameFiber* old_spawn(AmalgameClosure* c, i64 arg);

static int ran = 0;
static void* fn(void* env, void* arg) {
    (void) env; (void) arg;
    char* volatile p = (char*) GC_MALLOC(32);
    Amalgame_Async_FiberYield();
    GC_gcollect();
    p[0] = 1;
    ran++;
    return NULL;
}
static int count_live(void) {
#if AMASYNC_MMAP_STACKS
    int n = 0;
    for (_amasync_stack_hdr* h = _amasync_stacks.live; h; h = h->next) n++;
    return n;
#else
    return 0;
#endif
}
static void spawn_new(AmalgameClosure* c, int n) {
    for (int i = 0; i < n; i++) Amalgame_Async_FiberSpawn(c, i);
}

int main(void) {
    GC_INIT();
    AmalgameClosure* c = AmalgameClosure_new((void*) fn, NULL);
    spawn_new(c, 50);
    old_run();                                 /* new fibers, old scheduler */
    for (int i = 0; i < 50; i++) old_spawn(c, i);
    Amalgame_Async_SchedulerRun();             /* old fibers, new scheduler */
    int before = count_live();
    for (int i = 0; i < 4; i++) { GC_gcollect(); GC_invoke_finalizers(); }
    spawn_new(c, 1);                           /* reaps the finalized ones */
    int after = count_live();
    Amalgame_Async_SchedulerRun();
    printf("ran=%d live_before=%d live_after_reap=%d\n", ran, before, after);
    return (ran == 101 && after <= 1 + 5) ? 0 : 1;
}
