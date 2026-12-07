/* A simulated event source: virtual time and nothing else. Time moves only when
   the runtime has nothing left to do but wait, and then it jumps straight to the
   next timer, so waits cost nothing and runs are deterministic. It mirrors the
   libuv backend's ordering: a timer's ready runs when it fires, and its closed
   runs later in the same round, as a closing handle's callback does. */
#include <stdint.h>
#include <stdlib.h>

typedef struct Sim Sim;

typedef struct Timer {
    Sim *sim;
    uint64_t due;
    uint64_t seq;
    void (*ready)(void *);
    void (*closed)(void *, int);
    void *context;
    int fired;
    int closing;
    struct Timer *next;
} Timer;

struct Sim {
    uint64_t clock;
    uint64_t seq;
    Timer *timers; /* sorted by due, then seq */
    Timer *closing_head;
    Timer *closing_tail;
};

uint8_t *kable_sim_open(void) {
    Sim *sim = calloc(1, sizeof *sim);
    if (!sim) abort();
    return (uint8_t *)sim;
}

static void queue_closing(Sim *sim, Timer *timer) {
    timer->closing = 1;
    timer->next = NULL;
    if (sim->closing_tail) sim->closing_tail->next = timer; else sim->closing_head = timer;
    sim->closing_tail = timer;
}

static void drain_closing(Sim *sim) {
    while (sim->closing_head) {
        Timer *timer = sim->closing_head;
        sim->closing_head = timer->next;
        if (!sim->closing_head) sim->closing_tail = NULL;
        if (timer->closed) timer->closed(timer->context, timer->fired);
        free(timer);
    }
}

uint8_t kable_sim_alive(uint8_t *raw) {
    Sim *sim = (Sim *)raw;
    return sim->timers != NULL || sim->closing_head != NULL;
}

uint64_t kable_sim_now(uint8_t *raw) { return ((Sim *)raw)->clock; }

/* One round: fire what is due, then run the closing callbacks. */
static void round_of_events(Sim *sim) {
    while (sim->timers && sim->timers->due <= sim->clock) {
        Timer *timer = sim->timers;
        sim->timers = timer->next;
        timer->fired = 1;
        queue_closing(sim, timer);
        if (timer->ready) timer->ready(timer->context);
    }
    drain_closing(sim);
}

static void step(Sim *sim) {
    int due = sim->timers && sim->timers->due <= sim->clock;
    if (!due && !sim->closing_head && sim->timers) sim->clock = sim->timers->due;
    round_of_events(sim);
}

/* mode: 0 until nothing is left, 1 one round, 2 without advancing time. */
int32_t kable_sim_turn(uint8_t *raw, uint8_t mode) {
    Sim *sim = (Sim *)raw;
    if (mode == 2) round_of_events(sim);
    else if (mode == 1) { if (kable_sim_alive(raw)) step(sim); }
    else while (kable_sim_alive(raw)) step(sim);
    return kable_sim_alive(raw);
}

int32_t kable_sim_timer_start(uint8_t *raw, uint64_t ms, void (*ready)(void *),
    void (*closed)(void *, int), void *context, uint8_t **out) {
    Sim *sim = (Sim *)raw;
    Timer *timer = calloc(1, sizeof *timer);
    if (!timer) return -12;
    timer->sim = sim;
    timer->due = sim->clock + ms;
    timer->seq = sim->seq++;
    timer->ready = ready;
    timer->closed = closed;
    timer->context = context;
    Timer **at = &sim->timers;
    while (*at && ((*at)->due < timer->due || ((*at)->due == timer->due && (*at)->seq < timer->seq))) {
        at = &(*at)->next;
    }
    timer->next = *at;
    *at = timer;
    *out = (uint8_t *)timer;
    return 0;
}

void kable_sim_timer_cancel(uint8_t *raw_timer) {
    Timer *timer = (Timer *)raw_timer;
    if (!timer || timer->closing) return;
    Sim *sim = timer->sim;
    for (Timer **at = &sim->timers; *at; at = &(*at)->next) {
        if (*at == timer) { *at = timer->next; break; }
    }
    queue_closing(sim, timer);
}

/* Lets closing callbacks finish. A timer still pending is a leak. */
void kable_sim_close(uint8_t *raw) {
    Sim *sim = (Sim *)raw;
    drain_closing(sim);
    if (sim->timers) abort();
    free(sim);
}
