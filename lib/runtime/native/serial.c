/* A number no earlier runner had: a handle that names one runner's table is refused by any other. */
#include <stdint.h>
static uint64_t last;
uint64_t kable_runner_serial(void) { return __atomic_add_fetch(&last, 1, __ATOMIC_RELAXED); }
