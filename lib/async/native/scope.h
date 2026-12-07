#ifndef KABLE_ASYNC_SCOPE_H
#define KABLE_ASYNC_SCOPE_H

#include <stddef.h>
#include <stdint.h>

/* The owning plan and its completion state. */
typedef int32_t (*KablePlanFinish)(uint8_t *, uint8_t *, uint8_t);

/* The engine knows no event source. The caller supplies the backend's native
   handle and how to start and cancel a timer on it. A started timer calls ready
   when it fires and closed(context, fired) once its handle is released. */
typedef int (*KableTimerStart)(uint8_t *native, uint64_t ms, void (*ready)(void *),
    void (*closed)(void *, int), void *context, uint8_t **out);
typedef void (*KableTimerCancel)(uint8_t *timer);

/* Returns 1 and calls done once the root resolves and all resources retire.
   Returns 0 if the scope can be collected immediately, without a callback.
   A timed scope takes an absolute deadline on the clock `now` is read from. */
int kable_scope_start(uint8_t *raw, size_t root, uint8_t *native, KableTimerStart timer_start,
    KableTimerCancel timer_cancel, uint64_t now, uint64_t end_ms, uint8_t timed,
    void (*done)(void *), void *context);
void kable_scope_cancel(uint8_t *raw);

/* A successful start completes asynchronously on the backend. The context
   handed to an operation is the backend's native handle.
   Stop returns zero when it retires synchronously, or one when the callback
   must still run. */
typedef int32_t (*KableOperationStart)(uint8_t *, uint8_t *, void (*)(uint8_t *), uint8_t *);
typedef uint8_t (*KableOperationStop)(uint8_t *);
size_t kable_scope_add_operation(uint8_t *scope, uint8_t *context,
    KableOperationStart start, KableOperationStop stop);
/* Records an allocation failure during staging, before any work starts. */
void kable_scope_fail_allocation(uint8_t *scope);

/* Hooks the scheduler uses on a scope. */
int kable_scope_startable(uint8_t *scope);
void kable_scope_fail(uint8_t *scope, int32_t error);
uint8_t kable_scope_expired(uint8_t *scope);
void kable_scope_require_joined(uint8_t *scope);
uint8_t kable_scope_joined(uint8_t *scope);

#endif
