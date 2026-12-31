/* Compiled with -DAMASYNC_GC_STACKS: stands for a package object built
 * against an older copy of the header (GC-block stacks, scheduler that
 * does not hand mapped stacks back). */
#include "Amalgame_Async.h"
void old_run(void) { Amalgame_Async_SchedulerRun(); }
AmalgameFiber* old_spawn(AmalgameClosure* c, i64 arg) { return Amalgame_Async_FiberSpawn(c, arg); }
