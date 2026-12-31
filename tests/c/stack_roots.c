/* Fiber stacks as GC roots (v0.6.0). Objects referenced only from a
 * parked fiber's stack, or only from the stack of the code that called
 * SchedulerRun, must survive collections forced by other fibers.
 * A lost object is reclaimed, then overwritten by churn(): the sums
 * stop matching (or the walk crashes). */
#include "Amalgame_Async.h"
#include <stdio.h>

typedef struct Node { struct Node* next; long v; } Node;

static Node* make_list(long id, int n) {
    Node* h = NULL;
    for (int i = 0; i < n; i++) {
        Node* x = (Node*) GC_MALLOC(sizeof(Node));
        x->v = id * 1000 + i; x->next = h; h = x;
    }
    return h;
}
static long expect_sum(long id, int n) { return id * 1000 * n + (long) n * (n - 1) / 2; }
static long walk(Node* h) { long s = 0; for (; h; h = h->next) s += h->v; return s; }
static void churn(void) {   /* reuses freed Node-sized and larger blocks */
    for (int i = 0; i < 4000; i++) {
        char* p = (char*) GC_MALLOC(sizeof(Node)); memset(p, 0xAB, sizeof(Node));
        char* q = (char*) GC_MALLOC(48); memset(q, 0xAB, 48);
    }
}

#define NF 300
#define NN 40
static int bad = 0, done = 0;

static void* fiber_fn(void* env, void* arg) {
    (void) env;
    long id = (long) (intptr_t) arg;
    Node* volatile list = make_list(id, NN);
    for (int r = 0; r < 6; r++) {
        if (id % 3 == 0) Amalgame_Async_FiberSleep(1); else Amalgame_Async_FiberYield();
        if (id % 5 == 0) GC_gcollect();   /* ~360 forced collections */
        churn();
        if (walk(list) != expect_sum(id, NN)) bad++;
    }
    done++;
    return NULL;
}

int main(void) {
    GC_INIT();
    Node* volatile mainlist = make_list(999, NN);
    AmalgameClosure* c = AmalgameClosure_new((void*) fiber_fn, NULL);
    for (long i = 1; i <= NF; i++) Amalgame_Async_FiberSpawn(c, i);
    Amalgame_Async_SchedulerRun();
    int main_ok = walk(mainlist) == expect_sum(999, NN);
    printf("done=%d bad=%d main_ok=%d gcs=%lu\n", done, bad, main_ok, (unsigned long) GC_get_gc_no());
    return (done == NF && bad == 0 && main_ok) ? 0 : 1;
}
