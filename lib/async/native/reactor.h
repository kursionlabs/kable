#ifndef KABLE_REACTOR_H
#define KABLE_REACTOR_H

/* The reactor contract. The scheduler (sched.c) and the plan engine (scope.c)
   are written only against this header and never include a backend's headers.
   A backend supplies one implementation of everything declared here (today
   reactor_uv.c over libuv). It is chosen at link time, so dispatch is static.

   One reactor serves one thread. Callbacks run on the thread that turns it. */

#include <errno.h>
#include <stdint.h>

#define KABLE_ENOMEM (-ENOMEM)
#define KABLE_EINVAL (-EINVAL)

typedef struct KableReactor KableReactor;
typedef struct KableTimer KableTimer;

/* Opens a reactor. Returns NULL and sets *error (negative) on failure. */
KableReactor *kable_reactor_open(int32_t *error);
/* Lets handles the owner already closed finish closing, then frees the
   reactor. A handle still open is a leak and aborts. */
void kable_reactor_close(KableReactor *reactor);

/* Milliseconds on the clock every deadline uses. Monotonic. */
uint64_t kable_now_millis(void);
/* Refreshes the reactor's cached time so new timers measure from now. */
void kable_reactor_refresh(KableReactor *reactor);

enum { KABLE_TURN_RUN, KABLE_TURN_ONCE, KABLE_TURN_NOWAIT };
/* Delivers events. RUN returns when nothing is left to wait for, ONCE after one
   round of events (blocking for the first), NOWAIT without blocking. Returns
   nonzero while work remains. */
int kable_reactor_turn(KableReactor *reactor, int mode);
/* Whether anything is still registered that can produce an event. */
int kable_reactor_alive(KableReactor *reactor);
/* Aborts if any handle is still doing work. Idle persistent handles are fine. */
void kable_reactor_require_idle(KableReactor *reactor);
/* The backend's own handle, for backend operations such as sockets and files. */
void *kable_reactor_native(KableReactor *reactor);

/* On success, ready runs at expiry and closed runs when the handle is released.
   Cancellation skips ready. Either callback may be NULL. On error neither runs. */
int kable_timer_start(KableReactor *reactor, uint64_t ms, void (*ready)(void *),
    void (*closed)(void *, int), void *context, KableTimer **out);
/* Rearms a live timer using the current time. */
int kable_timer_restart(KableTimer *timer, uint64_t ms);
void kable_timer_cancel(KableTimer *timer);

#endif
