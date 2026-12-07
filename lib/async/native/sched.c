#define _GNU_SOURCE
/* The scheduler: tasks on their own stacks, cancellation, shields, deadlines and
   wait queues. It talks to the event source only through reactor.h. */
#include "scope.h"

#include <stdlib.h>
#include <sys/mman.h>
#include <ucontext.h>

/* A task is straight-line code on its own stack. Waiting on a plan parks the
   stack and returns to the loop, so one thread interleaves many tasks. */
typedef struct Task {
    ucontext_t context;
    ucontext_t *caller;
    void *stack;
    struct Runner *runner;
    void (*entry)(uint8_t *, uint8_t *);
    uint8_t *argument;
    int finished;
    int cancelled;
    int detached;
    uint8_t *scope;
    struct Task *waiting_on;
    int shield;
    uint64_t deadline;
    struct Task *joiner;
    struct Task *next;
    struct Task *all_next;
    struct Task *all_prev;
    int swept;
} Task;

typedef struct Runner {
    KableReactor *reactor;
    int start_error;
    int attempted;
    Task *current;
    Task *all;
    uint64_t deadline;
    Task *ready_head;
    Task *ready_tail;
    size_t live;
} Runner;


void kable_task_cancel(uint8_t *raw);
static void park_task(struct Task *task);
static void wake_task(void *context);
static KableReactor *runner_reactor(Runner *runner, int32_t *error);
enum { TASK_STACK = 256 * 1024 };
static _Thread_local Task *starting_task;


/* Opens the reactor on first use so a persistent handle can register on it. */
static KableReactor *runner_reactor(Runner *runner, int32_t *error) {
    if (!runner->attempted) {
        runner->attempted = 1;
        runner->reactor = kable_reactor_open(&runner->start_error);
    }
    *error = runner->start_error;
    return runner->reactor;
}

static void enqueue_task(Task *task) {
    Runner *runner = task->runner;
    task->next = NULL;
    if (runner->ready_tail) runner->ready_tail->next = task; else runner->ready_head = task;
    runner->ready_tail = task;
}

static void park_task(struct Task *task) { swapcontext(&task->context, task->caller); }

static void resume_task(Task *task) {
    Runner *runner = task->runner;
    ucontext_t here;
    Task *outer = runner->current;
    task->caller = &here;
    runner->current = task;
    starting_task = task;
    swapcontext(&here, &task->context);
    runner->current = outer;
    if (task->finished) {
        munmap(task->stack, TASK_STACK);
        runner->live--;
        if (task->all_prev) task->all_prev->all_next = task->all_next; else runner->all = task->all_next;
        if (task->all_next) task->all_next->all_prev = task->all_prev;
        if (task->joiner) enqueue_task(task->joiner);
        if (task->detached) free(task);
    }
}

/* Starts tasks spawned while another was running, once it parks or ends. */
static void start_ready(Runner *runner) {
    while (!runner->current && runner->ready_head) {
        Task *task = runner->ready_head;
        runner->ready_head = task->next;
        if (!runner->ready_head) runner->ready_tail = NULL;
        resume_task(task);
    }
}

static void wake_task(void *context) {
    Task *task = context;
    Runner *runner = task->runner;
    resume_task(task);
    start_ready(runner);
}

static void task_main(void) {
    Task *task = starting_task;
    task->entry((uint8_t *)task->runner, task->argument);
    task->finished = 1;
    setcontext(task->caller);
}

static uint8_t runner_run(Runner *runner, uint8_t *scope, size_t root, uint64_t end_ms, uint8_t timed) {
    if (!kable_scope_startable(scope)) return 0;

    if (!runner) {
        kable_scope_fail(scope, KABLE_ENOMEM);
        return 0;
    }
    int32_t error;
    KableReactor *reactor = runner_reactor(runner, &error);
    if (!reactor) {
        kable_scope_fail(scope, error);
        return 0;
    }

    uint64_t *own = runner->current ? &runner->current->deadline : &runner->deadline;
    if (*own && (!timed || *own < end_ms)) { end_ms = *own; timed = 1; }
    if (runner->current) {
        Task *task = runner->current;
        if (kable_scope_start(scope, root, reactor, end_ms, timed, wake_task, task)) {
            task->scope = scope;
            /* A cancelled task cancels whatever it starts next. */
            if (task->cancelled && !task->shield) kable_scope_cancel(task->scope);
            park_task(task);
            task->scope = NULL;
        }
        return kable_scope_expired(scope);
    }
    kable_scope_start(scope, root, reactor, end_ms, timed, NULL, NULL);
    if (kable_reactor_turn(reactor, KABLE_TURN_RUN) != 0) abort();
    kable_scope_require_joined(scope);
    /* Persistent handles may stay registered between runs, but none may still be
       doing work for a joined scope. */
    kable_reactor_require_idle(reactor);
    return kable_scope_expired(scope);
}

static void runner_close(Runner *runner) {
    if (runner->reactor) kable_reactor_close(runner->reactor);
    runner->reactor = NULL;
}

/* The backend's native handle, so a persistent handle such as a socket can
   register on the reactor. Opens the reactor on first use. */
void *kable_runner_loop(uint8_t *raw, int32_t *error) {
    Runner *runner = (Runner *)raw;
    if (!runner) { *error = KABLE_ENOMEM; return NULL; }
    KableReactor *reactor = runner_reactor(runner, error);
    return reactor ? kable_reactor_native(reactor) : NULL;
}

uint8_t kable_scope_run(uint8_t *raw, size_t root, uint64_t end_ms, uint8_t timed) {
    Runner runner = {0};
    uint8_t expired = runner_run(&runner, raw, root, end_ms, timed);
    runner_close(&runner);
    return expired;
}

uint8_t *kable_runner_new(void) {
    return (uint8_t *)calloc(1, sizeof(Runner));
}

uint8_t kable_runner_run(uint8_t *raw_runner, uint8_t *raw_scope, size_t root, uint64_t end_ms, uint8_t timed) {
    return runner_run((Runner *)raw_runner, raw_scope, root, end_ms, timed);
}

void kable_runner_free(uint8_t *raw) {
    Runner *runner = (Runner *)raw;
    if (!runner) return;
    runner_close(runner);
    free(runner);
}


/* Runs entry(runner, argument) as a task. It starts when the spawner parks or ends,
   or when wait is called, so spawning never reenters the caller. */
uint8_t *kable_runner_spawn(uint8_t *raw, void (*entry)(uint8_t *, uint8_t *), uint8_t *argument, uint8_t detached) {
    Runner *runner = (Runner *)raw;
    int32_t error;
    if (!runner_reactor(runner, &error)) abort();
    Task *task = calloc(1, sizeof *task);
    if (!task) abort();
    task->stack = mmap(NULL, TASK_STACK, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_STACK, -1, 0);
    if (task->stack == MAP_FAILED) abort();
    mprotect(task->stack, 4096, PROT_NONE);
    task->runner = runner;
    task->entry = entry;
    task->argument = argument;
    getcontext(&task->context);
    task->context.uc_stack.ss_sp = task->stack;
    task->context.uc_stack.ss_size = TASK_STACK;
    task->context.uc_link = NULL;
    makecontext(&task->context, task_main, 0);
    task->detached = detached;
    task->all_next = runner->all;
    if (runner->all) runner->all->all_prev = task;
    runner->all = task;
    runner->live++;
    enqueue_task(task);
    return (uint8_t *)task;
}

/* Drives every task to the end. Tasks that wait on nothing the loop can deliver are a bug. */
void kable_runner_wait(uint8_t *raw) {
    Runner *runner = (Runner *)raw;
    if (!runner->reactor) return;
    start_ready(runner);
    while (runner->live) {
        kable_reactor_turn(runner->reactor, KABLE_TURN_RUN);
        start_ready(runner);
        if (runner->live && !kable_reactor_alive(runner->reactor)) abort();
    }
}

/* Asks a task to stop. Whatever plan it is parked on is cancelled, and every
   plan it starts afterwards is cancelled at once. It still runs to its end. */
void kable_task_cancel(uint8_t *raw) {
    Task *task = (Task *)raw;
    if (task->finished) return;
    task->cancelled = 1;
    /* A shielded task is marked cancelled but keeps its plans running. */
    if (task->shield) return;
    if (task->scope) kable_scope_cancel(task->scope);
    /* A task parked in collect asks the task it waits for to stop too. */
    if (task->waiting_on) kable_task_cancel((uint8_t *)task->waiting_on);
}

/* Waits for a task to end. From another task this parks; from outside it drives the loop. */
void kable_task_join(uint8_t *raw) {
    Task *task = (Task *)raw;
    Runner *runner = task->runner;
    if (task->finished) return;
    if (runner->current) {
        Task *self = runner->current;
        task->joiner = self;
        self->waiting_on = task;
        if (self->cancelled && !self->shield) kable_task_cancel(raw);
        park_task(self);
        self->waiting_on = NULL;
        return;
    }
    start_ready(runner);
    while (!task->finished) {
        /* Return as soon as this task ends, even if others still have timers. */
        kable_reactor_turn(runner->reactor, KABLE_TURN_ONCE);
        start_ready(runner);
        if (!task->finished && !kable_reactor_alive(runner->reactor) && !runner->ready_head) abort();
    }
}

void kable_task_release(uint8_t *raw) { free(raw); }

/* Bounds every plan the current task, or the code outside any task, starts
   from now on. Returns the previous bound for kable_runner_restore_deadline.
   A bound can only tighten inside another one. */
uint64_t kable_runner_deadline(uint8_t *raw, uint64_t ms) {
    Runner *runner = (Runner *)raw;
    uint64_t *own = runner->current ? &runner->current->deadline : &runner->deadline;
    uint64_t previous = *own;
    uint64_t end = kable_now_millis() + ms;
    if (!previous || end < previous) *own = end;
    return previous;
}

void kable_runner_restore_deadline(uint8_t *raw, uint64_t previous) {
    Runner *runner = (Runner *)raw;
    *(runner->current ? &runner->current->deadline : &runner->deadline) = previous;
}

/* Whether the calling task has been asked to stop. */
uint8_t kable_runner_cancelled(uint8_t *raw) {
    Runner *runner = (Runner *)raw;
    return runner->current && runner->current->cancelled;
}

/* How many spawned tasks have not ended. */
uint64_t kable_runner_tasks(uint8_t *raw) { return ((Runner *)raw)->live; }

/* Cancels every live task but the caller. A cancelled task can end, and free
   itself, while it is being cancelled, so each pass restarts from the list head. */
static void cancel_every_task(Runner *runner) {
    for (;;) {
        Task *next = runner->all;
        while (next && (next->swept || next == runner->current || next->finished)) next = next->all_next;
        if (!next) return;
        next->swept = 1;
        kable_task_cancel((uint8_t *)next);
    }
}

/* Runs until every task has ended. Tasks still running when the grace period
   is over are cancelled and given time to unwind. */
void kable_runner_drain(uint8_t *raw, uint64_t grace_ms) {
    Runner *runner = (Runner *)raw;
    if (!runner->reactor) return;
    start_ready(runner);
    uint64_t end = kable_now_millis() + grace_ms;
    /* A timer with no callback keeps the reactor waking at the end of the grace period. */
    KableTimer *wake = NULL;
    if (kable_timer_start(runner->reactor, grace_ms, NULL, NULL, NULL, &wake) < 0) abort();
    int swept = 0;
    while (runner->live) {
        if (!swept && kable_now_millis() >= end) {
            swept = 1;
            cancel_every_task(runner);
            start_ready(runner);
            continue;
        }
        kable_reactor_turn(runner->reactor, KABLE_TURN_ONCE);
        start_ready(runner);
        if (runner->live && !kable_reactor_alive(runner->reactor)) abort();
    }
    kable_timer_cancel(wake);
    kable_reactor_turn(runner->reactor, KABLE_TURN_NOWAIT);
}

/* ---- wait queues ---- */

typedef struct {
    Task *head;
    Task *tail;
} WaitQueue;

uint8_t *kable_waitq_new(void) { return calloc(1, sizeof(WaitQueue)); }

void kable_waitq_free(uint8_t *raw) { free(raw); }

/* Parks the calling task until a wake and returns 1: the waker made it ready on
   purpose, so what it waited for was handed to it. Outside any task there is
   nothing to park, so this lets the loop make one step of progress and returns 0,
   and the caller must look again. */
uint8_t kable_waitq_park(uint8_t *raw_runner, uint8_t *raw) {
    Runner *runner = (Runner *)raw_runner;
    WaitQueue *queue = (WaitQueue *)raw;
    Task *task = runner->current;
    if (!task) {
        start_ready(runner);
        if (!kable_reactor_alive(runner->reactor) && !runner->ready_head) abort();
        kable_reactor_turn(runner->reactor, KABLE_TURN_ONCE);
        start_ready(runner);
        return 0;
    }
    task->next = NULL;
    if (queue->tail) queue->tail->next = task; else queue->head = task;
    queue->tail = task;
    park_task(task);
    return 1;
}

/* Makes the longest waiter ready and returns 1, or returns 0 if none waits.
   The waiter runs once the waker parks or ends. */
uint8_t kable_waitq_wake(uint8_t *raw) {
    WaitQueue *queue = (WaitQueue *)raw;
    Task *task = queue->head;
    if (!task) return 0;
    queue->head = task->next;
    if (!queue->head) queue->tail = NULL;
    enqueue_task(task);
    return 1;
}

/* Plans the calling task starts while shielded run to their end even if the task
   is cancelled. The task stays cancelled, so its plans start cancelled afterwards.
   Calls nest. Outside any task there is nothing to shield. */
void kable_runner_shield(uint8_t *raw, int delta) {
    Runner *runner = (Runner *)raw;
    if (runner->current) runner->current->shield += delta;
}
