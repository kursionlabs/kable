/* The libuv backend: the loop, its clock, and timers. */
#include <errno.h>
#include <stdint.h>
#include <stdlib.h>
#include <pthread.h>
#include <uv.h>

/* The native handle points at the loop, which is the first member. Posted work
   waits in a queue that any thread may add to; one async handle wakes the loop. */
typedef struct Posted {
    void (*run)(uint8_t *);
    uint8_t *arg;
    struct Posted *next;
} Posted;

typedef struct {
    uv_loop_t loop;
    uv_async_t wake;
    pthread_mutex_t lock;
    Posted *head, *tail;
    int held;
} UvLoop;

static void run_posted(uv_async_t *handle) {
    UvLoop *state = handle->data;
    for (;;) {
        pthread_mutex_lock(&state->lock);
        Posted *job = state->head;
        if (job) {
            state->head = job->next;
            if (!state->head) state->tail = NULL;
        }
        pthread_mutex_unlock(&state->lock);
        if (!job) return;
        void (*run)(uint8_t *) = job->run;
        uint8_t *arg = job->arg;
        free(job);
        run(arg);
    }
}

/* Returns NULL and sets *error on failure. */
uint8_t *kable_uv_open(int32_t *error) {
    UvLoop *state = calloc(1, sizeof *state);
    if (!state) { *error = -ENOMEM; return NULL; }
    int status = uv_loop_init(&state->loop);
    if (status < 0) { free(state); *error = status; return NULL; }
    pthread_mutex_init(&state->lock, NULL);
    state->wake.data = state;
    status = uv_async_init(&state->loop, &state->wake, run_posted);
    if (status < 0) {
        uv_loop_close(&state->loop);
        free(state);
        *error = status;
        return NULL;
    }
    /* The wake handle must not keep the loop alive by itself. */
    uv_unref((uv_handle_t *)&state->wake);
    *error = 0;
    return (uint8_t *)state;
}

void kable_uv_post(uint8_t *raw, void (*run)(uint8_t *), uint8_t *arg) {
    UvLoop *state = (UvLoop *)raw;
    Posted *job = calloc(1, sizeof *job);
    if (!job) abort();
    job->run = run;
    job->arg = arg;
    pthread_mutex_lock(&state->lock);
    if (state->tail) state->tail->next = job; else state->head = job;
    state->tail = job;
    pthread_mutex_unlock(&state->lock);
    uv_async_send(&state->wake);
}

static void ignore_close(uv_handle_t *handle) { (void)handle; }

/* Lets handles the owner already closed finish closing. A handle still open is a leak. */
void kable_uv_close(uint8_t *raw) {
    UvLoop *state = (UvLoop *)raw;
    if (!state) return;
    /* Work posted but not yet delivered still runs, as on the simulator, so what it releases is released. */
    run_posted(&state->wake);
    uv_close((uv_handle_t *)&state->wake, ignore_close);
    uv_run(&state->loop, UV_RUN_DEFAULT);
    if (uv_loop_close(&state->loop) != 0) abort();
    while (state->head) {
        Posted *job = state->head;
        state->head = job->next;
        free(job);
    }
    pthread_mutex_destroy(&state->lock);
    free(state);
}

uint64_t kable_uv_now(uint8_t *raw) { (void)raw; return uv_hrtime() / 1000000; }

void kable_uv_refresh(uint8_t *raw) { uv_update_time((uv_loop_t *)raw); }

/* mode: 0 run until nothing is left, 1 one round of events, 2 without blocking. */
int32_t kable_uv_turn(uint8_t *raw, uint8_t mode) {
    uv_run_mode native = mode == 1 ? UV_RUN_ONCE : mode == 2 ? UV_RUN_NOWAIT : UV_RUN_DEFAULT;
    /* The wake handle only counts toward the loop being alive while an event source is held, and a
       loop that is not alive skips its poll. Deliver what is already queued here so a post needs
       no hold to be seen. */
    run_posted(&((UvLoop *)raw)->wake);
    return uv_run((uv_loop_t *)raw, native);
}

uint8_t kable_uv_alive(uint8_t *raw) {
    UvLoop *state = (UvLoop *)raw;
    pthread_mutex_lock(&state->lock);
    int queued = state->head != NULL;
    pthread_mutex_unlock(&state->lock);
    return queued || uv_loop_alive(&state->loop) != 0;
}

static void require_idle_handle(uv_handle_t *handle, void *context) {
    /* The wake handle is ref'd while an external source can still post. */
    if (handle == (uv_handle_t *)&((UvLoop *)context)->wake) return;
    if ((uv_is_active(handle) && uv_has_ref(handle)) || uv_is_closing(handle)) abort();
}

void kable_uv_require_idle(uint8_t *raw) { uv_walk((uv_loop_t *)raw, require_idle_handle, raw); }

void kable_uv_hold(uint8_t *raw) {
    UvLoop *state = (UvLoop *)raw;
    if (state->held++ == 0) uv_ref((uv_handle_t *)&state->wake);
}

void kable_uv_unhold(uint8_t *raw) {
    UvLoop *state = (UvLoop *)raw;
    if (--state->held == 0) uv_unref((uv_handle_t *)&state->wake);
}

typedef struct KableTimer KableTimer;
struct KableTimer {
    uv_timer_t handle;
    void (*ready)(void *);
    void (*closed)(void *, int);
    void *context;
    int fired;
};

static void timer_closed(uv_handle_t *handle) {
    KableTimer *timer = handle->data;
    if (timer->closed) timer->closed(timer->context, timer->fired);
    free(timer);
}

void kable_uv_timer_cancel(uint8_t *raw) {
    KableTimer *timer = (KableTimer *)raw;
    if (timer && !uv_is_closing((uv_handle_t *)&timer->handle)) {
        uv_close((uv_handle_t *)&timer->handle, timer_closed);
    }
}

static void timer_ready(uv_timer_t *handle) {
    KableTimer *timer = handle->data;
    if (uv_is_closing((uv_handle_t *)handle)) return;
    timer->fired = 1;
    kable_uv_timer_cancel((uint8_t *)timer);
    if (timer->ready) timer->ready(timer->context);
}

int32_t kable_uv_timer_start(uint8_t *native, uint64_t ms, void (*ready)(void *),
    void (*closed)(void *, int), void *context, uint8_t **out) {
    KableTimer *timer = calloc(1, sizeof *timer);
    if (!timer) return UV_ENOMEM;
    int status = uv_timer_init((uv_loop_t *)native, &timer->handle);
    if (status < 0) {
        free(timer);
        return status;
    }
    timer->handle.data = timer;
    status = uv_timer_start(&timer->handle, timer_ready, ms, 0);
    if (status < 0) {
        kable_uv_timer_cancel((uint8_t *)timer);
        return status;
    }
    timer->ready = ready;
    timer->closed = closed;
    timer->context = context;
    *out = (uint8_t *)timer;
    return 0;
}
