/* The calling thread's identity: the address of a thread-local, distinct
   for every live thread. */
#include <stdint.h>
static _Thread_local char here;
uintptr_t kable_thread_id(void) { return (uintptr_t)&here; }
