/* The libuv backend: the loop, its clock, and timers. */
#include <errno.h>
#include <stdint.h>
#include <stdlib.h>
#include <uv.h>

/* The native handle is the loop itself. Returns NULL and sets *error on failure. */
uint8_t *kable_uv_open(int32_t *error) {
    uv_loop_t *loop = calloc(1, sizeof *loop);
    if (!loop) { *error = -ENOMEM; return NULL; }
    int status = uv_loop_init(loop);
    if (status < 0) { free(loop); *error = status; return NULL; }
    *error = 0;
    return (uint8_t *)loop;
}

/* Lets handles the owner already closed finish closing. A handle still open is a leak. */
void kable_uv_close(uint8_t *raw) {
    uv_loop_t *loop = (uv_loop_t *)raw;
    if (!loop) return;
    uv_run(loop, UV_RUN_DEFAULT);
    if (uv_loop_close(loop) != 0) abort();
    free(loop);
}

uint64_t kable_uv_now(uint8_t *raw) { (void)raw; return uv_hrtime() / 1000000; }

void kable_uv_refresh(uint8_t *raw) { uv_update_time((uv_loop_t *)raw); }

/* mode: 0 run until nothing is left, 1 one round of events, 2 without blocking. */
int32_t kable_uv_turn(uint8_t *raw, uint8_t mode) {
    uv_run_mode native = mode == 1 ? UV_RUN_ONCE : mode == 2 ? UV_RUN_NOWAIT : UV_RUN_DEFAULT;
    return uv_run((uv_loop_t *)raw, native);
}

uint8_t kable_uv_alive(uint8_t *raw) { return uv_loop_alive((uv_loop_t *)raw) != 0; }

static void require_idle_handle(uv_handle_t *handle, void *context) {
    (void)context;
    if ((uv_is_active(handle) && uv_has_ref(handle)) || uv_is_closing(handle)) abort();
}

void kable_uv_require_idle(uint8_t *raw) { uv_walk((uv_loop_t *)raw, require_idle_handle, NULL); }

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
