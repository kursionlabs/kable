/* The libuv backend for the runtime. It only records completions: no callback reaches
   runtime state. A completion is an (id, status) pair in a queue the loop thread owns. */
#include <stdint.h>
#include <stdlib.h>
#include <uv.h>

typedef struct { uintptr_t id; int32_t status; } Completion;

typedef struct Timer Timer;
typedef struct {
    uv_loop_t loop;
    Completion *queue;
    size_t head, count, capacity;
    Timer *timers; /* timers still armed, so cancel can find one by id */
} Uvio;

struct Timer {
    uv_timer_t handle;
    uintptr_t id;
    Uvio *state;
    Timer *next, *prev;
};

static void record(Uvio *state, uintptr_t id, int32_t status) {
    if (state->head + state->count == state->capacity) {
        if (state->head > 0) {
            for (size_t i = 0; i < state->count; i++) state->queue[i] = state->queue[state->head + i];
            state->head = 0;
        } else {
            size_t capacity = state->capacity ? state->capacity * 2 : 16;
            Completion *grown = realloc(state->queue, capacity * sizeof *grown);
            if (!grown) abort();
            state->queue = grown;
            state->capacity = capacity;
        }
    }
    state->queue[state->head + state->count++] = (Completion){ id, status };
}

uint8_t *kable_uvio_open(int32_t *error) {
    Uvio *state = calloc(1, sizeof *state);
    if (!state) { *error = -12; return NULL; }
    int status = uv_loop_init(&state->loop);
    if (status < 0) { free(state); *error = status; return NULL; }
    *error = 0;
    return (uint8_t *)state;
}

static void timer_closed(uv_handle_t *handle) { free(handle->data); }

static void unlink_timer(Timer *timer) {
    if (timer->prev) timer->prev->next = timer->next; else timer->state->timers = timer->next;
    if (timer->next) timer->next->prev = timer->prev;
    timer->next = timer->prev = NULL;
}

static void timer_fired(uv_timer_t *handle) {
    Timer *timer = handle->data;
    record(timer->state, timer->id, 0);
    unlink_timer(timer);
    uv_close((uv_handle_t *)&timer->handle, timer_closed);
}

/* Starts a timer for op `id`; returns 0 or a negative libuv code. */
int32_t kable_uvio_timer(uint8_t *raw, uintptr_t id, uint64_t ms) {
    Uvio *state = (Uvio *)raw;
    Timer *timer = calloc(1, sizeof *timer);
    if (!timer) return -12;
    int status = uv_timer_init(&state->loop, &timer->handle);
    if (status < 0) { free(timer); return status; }
    timer->handle.data = timer;
    timer->id = id;
    timer->state = state;
    status = uv_timer_start(&timer->handle, timer_fired, ms, 0);
    if (status < 0) { uv_close((uv_handle_t *)&timer->handle, timer_closed); return status; }
    timer->next = state->timers;
    if (state->timers) state->timers->prev = timer;
    state->timers = timer;
    return 0;
}

/* Stops whatever is armed for `id`. A completion already recorded stays; the runtime drops it. */
void kable_uvio_cancel(uint8_t *raw, uintptr_t id) {
    Uvio *state = (Uvio *)raw;
    for (Timer *timer = state->timers; timer; timer = timer->next) {
        if (timer->id == id) {
            unlink_timer(timer);
            uv_timer_stop(&timer->handle);
            uv_close((uv_handle_t *)&timer->handle, timer_closed);
            return;
        }
    }
}

/* Pops the next recorded completion into *out. */
uint8_t kable_uvio_poll(uint8_t *raw, Completion *out) {
    Uvio *state = (Uvio *)raw;
    if (state->count == 0) return 0;
    *out = state->queue[state->head++];
    state->count--;
    return 1;
}

/* Runs the loop once, waiting if `block`. False when nothing is armed. */
uint8_t kable_uvio_turn(uint8_t *raw, uint8_t block) {
    Uvio *state = (Uvio *)raw;
    if (!uv_loop_alive(&state->loop)) return 0;
    uv_run(&state->loop, block ? UV_RUN_ONCE : UV_RUN_NOWAIT);
    return 1;
}

uint64_t kable_uvio_now(uint8_t *raw) { (void)raw; return uv_hrtime() / 1000000; }

static void ignore_close(uv_handle_t *handle) { (void)handle; }
static void close_walked(uv_handle_t *handle, void *arg) {
    (void)arg;
    if (!uv_is_closing(handle)) uv_close(handle, handle->data && handle->type == UV_TIMER ? timer_closed : ignore_close);
}

void kable_uvio_close(uint8_t *raw) {
    Uvio *state = (Uvio *)raw;
    uv_walk(&state->loop, close_walked, NULL);
    uv_run(&state->loop, UV_RUN_DEFAULT);
    uv_loop_close(&state->loop);
    free(state->queue);
    free(state);
}
