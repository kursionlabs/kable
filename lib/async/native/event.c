/* A counted event that foreign code can raise. Waiting is an operation like any
   other; raising it is one call that may come from any thread, because it only
   posts to the backend. The event knows no backend: the caller gives it the
   backend's native handle and its post function. */
#include <stdatomic.h>
#include <stdint.h>
#include <stdlib.h>

typedef void (*EventPost)(uint8_t *native, void (*run)(uint8_t *), uint8_t *arg);

typedef void (*EventHold)(uint8_t *native);

typedef struct {
    atomic_int refs;      /* every holder: the waiter, each trigger, each posted call */
    atomic_int triggers;  /* triggers alive; the backend is held while any is */
    uint8_t *native;
    EventPost post;
    EventHold unhold;
    void (*done)(uint8_t *);
    uint8_t *context;
    int waiting;
    int count;
} Event;

/* One reference and one trigger belong to the opener. While a trigger is alive the
   backend is held, so waiting for a raise is not mistaken for a deadlock. Call on
   the loop thread. */
uint8_t *kable_event_new(uint8_t *native, EventPost post, EventHold hold, EventHold unhold) {
    Event *event = calloc(1, sizeof *event);
    if (!event) abort();
    atomic_init(&event->refs, 2);
    atomic_init(&event->triggers, 1);
    event->native = native;
    event->post = post;
    event->unhold = unhold;
    hold(native);
    return (uint8_t *)event;
}

static void release(Event *event) {
    if (atomic_fetch_sub(&event->refs, 1) == 1) free(event);
}

void kable_event_release(uint8_t *raw) { release((Event *)raw); }

/* Another trigger, for foreign code. Safe from any thread. */
void kable_event_retain(uint8_t *raw) {
    Event *event = (Event *)raw;
    atomic_fetch_add(&event->triggers, 1);
    atomic_fetch_add(&event->refs, 1);
}

static void unheld(uint8_t *raw) {
    Event *event = (Event *)raw;
    event->unhold(event->native);
    release(event);
}

/* Drops a trigger. The last one lets the backend go, on the loop thread. Safe from any thread. */
void kable_event_release_trigger(uint8_t *raw) {
    Event *event = (Event *)raw;
    if (atomic_fetch_sub(&event->triggers, 1) == 1) {
        atomic_fetch_add(&event->refs, 1);
        event->post(event->native, unheld, raw);
    }
    release(event);
}

/* Runs on the loop thread: ends the wait if there is one, or is counted for later. */
static void raised(uint8_t *raw) {
    Event *event = (Event *)raw;
    if (event->waiting) {
        event->waiting = 0;
        event->done(event->context);
    } else {
        event->count++;
    }
    release(event);
}

/* Raises the event once. Safe from any thread. */
void kable_event_fire(uint8_t *raw) {
    Event *event = (Event *)raw;
    atomic_fetch_add(&event->refs, 1);
    event->post(event->native, raised, raw);
}

/* A wait cannot finish inside its own start, so an event already raised finishes
   through the backend like a fresh one. */
static void ready(uint8_t *raw) {
    Event *event = (Event *)raw;
    if (event->waiting) {
        event->waiting = 0;
        event->done(event->context);
    } else {
        event->count++; /* the wait was cancelled: give the raise back */
    }
    release(event);
}

int32_t kable_event_start(uint8_t *raw, uint8_t *native, void (*done)(uint8_t *), uint8_t *context) {
    (void)native;
    Event *event = (Event *)raw;
    event->waiting = 1;
    event->done = done;
    event->context = context;
    if (event->count > 0) {
        event->count--;
        atomic_fetch_add(&event->refs, 1);
        event->post(event->native, ready, raw);
    }
    return 0;
}

uint8_t kable_event_stop(uint8_t *raw) {
    ((Event *)raw)->waiting = 0;
    return 0;
}
