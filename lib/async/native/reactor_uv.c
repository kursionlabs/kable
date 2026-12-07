#include "reactor.h"

#include <stdlib.h>
#include <uv.h>

struct KableReactor {
    uv_loop_t loop;
};

KableReactor *kable_reactor_open(int32_t *error) {
    KableReactor *reactor = calloc(1, sizeof *reactor);
    if (!reactor) { *error = KABLE_ENOMEM; return NULL; }
    int status = uv_loop_init(&reactor->loop);
    if (status < 0) { free(reactor); *error = status; return NULL; }
    *error = 0;
    return reactor;
}

void kable_reactor_close(KableReactor *reactor) {
    if (!reactor) return;
    /* Handles the owner closed finish closing here. A handle still open is a leak. */
    uv_run(&reactor->loop, UV_RUN_DEFAULT);
    if (uv_loop_close(&reactor->loop) != 0) abort();
    free(reactor);
}

uint64_t kable_now_millis(void) { return uv_hrtime() / 1000000; }

void kable_reactor_refresh(KableReactor *reactor) { uv_update_time(&reactor->loop); }

int kable_reactor_turn(KableReactor *reactor, int mode) {
    uv_run_mode native = mode == KABLE_TURN_ONCE ? UV_RUN_ONCE
        : mode == KABLE_TURN_NOWAIT ? UV_RUN_NOWAIT : UV_RUN_DEFAULT;
    return uv_run(&reactor->loop, native);
}

int kable_reactor_alive(KableReactor *reactor) { return uv_loop_alive(&reactor->loop); }

static void require_idle_handle(uv_handle_t *handle, void *context) {
    (void)context;
    if ((uv_is_active(handle) && uv_has_ref(handle)) || uv_is_closing(handle)) abort();
}

void kable_reactor_require_idle(KableReactor *reactor) {
    uv_walk(&reactor->loop, require_idle_handle, NULL);
}

void *kable_reactor_native(KableReactor *reactor) { return &reactor->loop; }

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

void kable_timer_cancel(KableTimer *timer) {
    if (timer && !uv_is_closing((uv_handle_t *)&timer->handle)) {
        uv_close((uv_handle_t *)&timer->handle, timer_closed);
    }
}

static void timer_ready(uv_timer_t *handle) {
    KableTimer *timer = handle->data;
    if (uv_is_closing((uv_handle_t *)handle)) return;
    timer->fired = 1;
    kable_timer_cancel(timer);
    if (timer->ready) timer->ready(timer->context);
}

int kable_timer_restart(KableTimer *timer, uint64_t ms) {
    if (!timer || uv_is_closing((uv_handle_t *)&timer->handle)) return UV_EINVAL;
    uv_update_time(timer->handle.loop);
    return uv_timer_start(&timer->handle, timer_ready, ms, 0);
}

int kable_timer_start(KableReactor *reactor, uint64_t ms, void (*ready)(void *),
    void (*closed)(void *, int), void *context, KableTimer **out) {
    KableTimer *timer = calloc(1, sizeof *timer);
    if (!timer) return UV_ENOMEM;
    int status = uv_timer_init(&reactor->loop, &timer->handle);
    if (status < 0) {
        free(timer);
        return status;
    }
    timer->handle.data = timer;
    status = uv_timer_start(&timer->handle, timer_ready, ms, 0);
    if (status < 0) {
        kable_timer_cancel(timer);
        return status;
    }
    timer->ready = ready;
    timer->closed = closed;
    timer->context = context;
    *out = timer;
    return 0;
}
