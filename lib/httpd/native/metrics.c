/* Counters a server updates as it runs. One server updates them from one thread,
   so plain integers are enough. A null handle ignores every update. */
#include <stdint.h>
#include <stdlib.h>

enum { COUNTERS = 16 };

typedef struct { uint64_t value[COUNTERS]; } Metrics;

uint8_t *kable_metrics_open(void) { return calloc(1, sizeof(Metrics)); }

void kable_metrics_close(uint8_t *raw) { free(raw); }

void kable_metrics_add(uint8_t *raw, uint32_t index, uint64_t delta) {
    if (raw && index < COUNTERS) ((Metrics *)raw)->value[index] += delta;
}

void kable_metrics_sub(uint8_t *raw, uint32_t index, uint64_t delta) {
    if (raw && index < COUNTERS) ((Metrics *)raw)->value[index] -= delta;
}

uint64_t kable_metrics_get(uint8_t *raw, uint32_t index) {
    return raw && index < COUNTERS ? ((Metrics *)raw)->value[index] : 0;
}
