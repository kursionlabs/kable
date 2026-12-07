#define _GNU_SOURCE
/* The task layer: tasks on their own stacks, cancellation, shields, deadlines and
   wait queues. It knows no event source. Whatever must wait for the backend
   (turning the reactor, timers) is done by the caller, which loops around the
   primitives here. */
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
    int woken_inline; /* done ran while the task itself was running */
} Task;

typedef struct Runner {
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
enum { TASK_STACK = 256 * 1024 };
static _Thread_local Task *starting_task;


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
    /* A scope can join while its own task is still running, when the task cancels it before
       parking. There is nothing to resume: the task just must not park. */
    if (runner->current == task) { task->woken_inline = 1; return; }
    resume_task(task);
    start_ready(runner);
}

static void task_main(void) {
    Task *task = starting_task;
    task->entry((uint8_t *)task->runner, task->argument);
    task->finished = 1;
    setcontext(task->caller);
}

/* Starts a scope for the running task and parks it, or starts it for code outside
   any task. Returns 1 when the caller is outside any task and must now drive the
   backend until the scope joins; otherwise the scope has finished. */
int kable_runner_run(uint8_t *raw_runner, uint8_t *scope, size_t root, uint64_t end_ms, uint8_t timed,
    uint8_t *native, KableTimerStart timer_start, KableTimerCancel timer_cancel, uint64_t now) {
    Runner *runner = (Runner *)raw_runner;
    uint64_t *own = runner->current ? &runner->current->deadline : &runner->deadline;
    /* A bound is stored as its time plus one, so that zero can mean "none". */
    if (*own && (!timed || *own - 1 < end_ms)) { end_ms = *own - 1; timed = 1; }
    if (runner->current) {
        Task *task = runner->current;
        if (kable_scope_start(scope, root, native, timer_start, timer_cancel, now, end_ms, timed,
                wake_task, task)) {
            task->scope = scope;
            /* A cancelled task cancels whatever it starts next. */
            task->woken_inline = 0;
            if (task->cancelled && !task->shield) kable_scope_cancel(task->scope);
            if (!task->woken_inline) park_task(task);
            task->woken_inline = 0;
            task->scope = NULL;
        }
        return 0;
    }
    return kable_scope_start(scope, root, native, timer_start, timer_cancel, now, end_ms, timed, NULL, NULL);
}

uint8_t *kable_runner_new(void) {
    return (uint8_t *)calloc(1, sizeof(Runner));
}

void kable_runner_free(uint8_t *raw) { free(raw); }

/* Starts tasks that are ready and not started. */
void kable_runner_start_ready(uint8_t *raw) { start_ready((Runner *)raw); }

uint8_t kable_runner_ready_pending(uint8_t *raw) { return ((Runner *)raw)->ready_head != NULL; }

/* Runs entry(runner, argument) as a task. It starts when the spawner parks or ends,
   or when wait is called, so spawning never reenters the caller. */
uint8_t *kable_runner_spawn(uint8_t *raw, void (*entry)(uint8_t *, uint8_t *), uint8_t *argument, uint8_t detached) {
    Runner *runner = (Runner *)raw;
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

/* Asks a task to stop. Whatever plan it is parked on is cancelled, and every
   plan it starts afterwards is cancelled at once. It still runs to its end. */
void kable_task_cancel(uint8_t *raw) {
    Task *task = (Task *)raw;
    if (task->finished) return;
    task->cancelled = 1;
    /* A shielded task is marked cancelled but keeps its plans running. */
    if (task->shield) return;
    /* Cancelling a scope can run the task to its end, and a detached task frees itself
       there, so nothing may touch the task afterwards. A task is parked in a scope or in
       a join, never both. */
    uint8_t *scope = task->scope;
    Task *waiting_on = task->waiting_on;
    if (scope) kable_scope_cancel(scope);
    /* A task parked in collect asks the task it waits for to stop too. */
    else if (waiting_on) kable_task_cancel((uint8_t *)waiting_on);
}

/* Waits for a task to end. From another task this parks and returns 0. From outside
   it returns 1 while the task still runs, and the caller drives the backend and asks again. */
int kable_task_join(uint8_t *raw) {
    Task *task = (Task *)raw;
    Runner *runner = task->runner;
    if (task->finished) return 0;
    if (runner->current) {
        Task *self = runner->current;
        task->joiner = self;
        self->waiting_on = task;
        if (self->cancelled && !self->shield) kable_task_cancel(raw);
        park_task(self);
        self->waiting_on = NULL;
        return 0;
    }
    return 1;
}

uint8_t kable_task_finished(uint8_t *raw) { return ((Task *)raw)->finished != 0; }

void kable_task_release(uint8_t *raw) { free(raw); }

/* Bounds every plan the current task, or the code outside any task, starts
   from now on, until the absolute time end_ms. Returns the previous bound, opaque, for
   kable_runner_restore_deadline. A bound can only tighten inside another one. */
uint64_t kable_runner_deadline(uint8_t *raw, uint64_t end) {
    Runner *runner = (Runner *)raw;
    uint64_t *own = runner->current ? &runner->current->deadline : &runner->deadline;
    uint64_t previous = *own;
    if (!previous || end + 1 < previous) *own = end + 1;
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
void kable_runner_cancel_all(uint8_t *raw) {
    Runner *runner = (Runner *)raw;
    for (;;) {
        Task *next = runner->all;
        while (next && (next->swept || next == runner->current || next->finished)) next = next->all_next;
        if (!next) return;
        next->swept = 1;
        kable_task_cancel((uint8_t *)next);
    }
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
   nothing to park, so this returns 0 and the caller lets the backend make one step
   of progress and looks again. */
uint8_t kable_waitq_park(uint8_t *raw_runner, uint8_t *raw) {
    Runner *runner = (Runner *)raw_runner;
    WaitQueue *queue = (WaitQueue *)raw;
    Task *task = runner->current;
    if (!task) return 0;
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
