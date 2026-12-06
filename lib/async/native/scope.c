#define _GNU_SOURCE
#include "scope.h"
#include "timer.h"

#include <stdlib.h>
#include <sys/mman.h>
#include <ucontext.h>

enum { TIMER, PAIR, OPERATION };
/* Matches the event bridge in async/lib.kur. */
enum { BEGIN, STARTED, RETIRED, PENDING, COMPLETE, CANCEL, TAKE_CANCEL, RESULT, DESTROY, JOINED };
/* STARTED and RETIRED use a leaf ID or this separate parent timer ID. */
static const size_t PARENT_TIMER_ID = SIZE_MAX;
/* Matches the status decoding in async/lib.kur. Negative codes are backend startup errors. */
enum { SCOPE_NOT_STARTED = 4, SCOPE_INVALID_PLAN, SCOPE_INVALID_RESULT };

typedef size_t (*policy_add_leaf)(uint8_t *);
typedef size_t (*policy_add_pair)(uint8_t *, uint8_t, size_t, size_t);
typedef size_t (*policy_event)(uint8_t *, uint8_t, size_t);

typedef struct Scope Scope;

typedef struct {
    Scope *scope;
    KableTimer *timer;
    uint8_t *operation;
    KableOperationStart start;
    KableOperationStop stop;
    int active;
    size_t id;
    uint64_t ms;
    int kind;
} Node;

struct Scope {
    KableTimer *deadline;
    void (*done)(void *);
    void *context;
    Node *nodes;
    size_t count;
    size_t capacity;
    uint8_t *policy;
    policy_add_leaf add_leaf;
    policy_add_pair add_pair;
    policy_event event;
    uint64_t host_key;
    uint64_t deadline_ms;
    uint8_t *host;
    int start_error;
    int invalid_plan;
    int driven;
    uint8_t deadline_expired;
};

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
    uv_loop_t loop;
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
uv_loop_t *kable_runner_loop(uint8_t *raw, int32_t *error);
enum { TASK_STACK = 256 * 1024 };
static _Thread_local Task *starting_task;

uint8_t *kable_scope_new(uint8_t *policy, policy_add_leaf add_leaf,
    policy_add_pair add_pair, policy_event event) {
    Scope *scope = calloc(1, sizeof *scope);
    if (scope) {
        scope->policy = policy;
        scope->add_leaf = add_leaf;
        scope->add_pair = add_pair;
        scope->event = event;
    }
    return (uint8_t *)scope;
}

static size_t report(Scope *scope, uint8_t event, size_t id) {
    return scope->event(scope->policy, event, id);
}

/* Plans register children before parents. The array stays fixed once driven. */
static int reserve_node(Scope *scope) {
    if (!scope || scope->driven || scope->invalid_plan || scope->start_error < 0) return 0;

    if (scope->count == scope->capacity) {
        if (scope->capacity > SIZE_MAX / sizeof(Node) / 2) {
            scope->start_error = UV_ENOMEM;
            return 0;
        }
        size_t capacity = scope->capacity ? scope->capacity * 2 : 8;
        Node *nodes = realloc(scope->nodes, capacity * sizeof *nodes);
        if (!nodes) {
            scope->start_error = UV_ENOMEM;
            return 0;
        }
        scope->nodes = nodes;
        scope->capacity = capacity;
    }
    return 1;
}

static size_t append_node(Scope *scope, size_t index, Node node) {
    if (index != scope->count) {
        scope->invalid_plan = 1;
        return SIZE_MAX;
    }
    node.scope = scope;
    node.id = index;
    scope->nodes[scope->count++] = node;
    return index;
}

static size_t append_leaf(Scope *scope, Node node) {
    return append_node(scope, scope->add_leaf(scope->policy), node);
}

size_t kable_scope_add_timer(uint8_t *raw, uint64_t ms) {
    Scope *scope = (Scope *)raw;
    if (!reserve_node(scope)) return SIZE_MAX;
    return append_leaf(scope, (Node){ .kind = TIMER, .ms = ms });
}

size_t kable_scope_add_pair(uint8_t *raw, uint8_t kind, size_t first, size_t second) {
    Scope *scope = (Scope *)raw;
    if (!reserve_node(scope)) return SIZE_MAX;
    size_t index = scope->add_pair(scope->policy, kind, first, second);
    return append_node(scope, index, (Node){ .kind = PAIR });
}

void kable_scope_fail_allocation(uint8_t *raw) {
    Scope *scope = (Scope *)raw;
    if (scope && !scope->driven && !scope->invalid_plan && scope->start_error == 0) {
        scope->start_error = UV_ENOMEM;
    }
}

uint8_t *kable_scope_require_host(uint8_t *raw, uint64_t key) {
    Scope *scope = (Scope *)raw;
    if (!scope || scope->driven) return NULL;
    if (scope->host_key || !key) {
        scope->invalid_plan = 1;
        return NULL;
    }
    scope->host_key = key;
    return raw;
}

uint64_t kable_scope_host_key(uint8_t *raw) {
    return raw ? ((Scope *)raw)->host_key : 0;
}

void kable_scope_set_host(uint8_t *raw, uint8_t *host) {
    ((Scope *)raw)->host = host;
}

uint8_t *kable_scope_host(uint8_t *raw) {
    return ((Scope *)raw)->host;
}

size_t kable_scope_add_operation(uint8_t *raw, uint8_t *context,
    KableOperationStart start, KableOperationStop stop) {
    Scope *scope = (Scope *)raw;
    if (!reserve_node(scope)) return SIZE_MAX;
    return append_leaf(scope, (Node){
        .kind = OPERATION, .operation = context, .start = start, .stop = stop,
    });
}

static void cancel_operations(Scope *scope) {
    size_t id;
    while ((id = report(scope, TAKE_CANCEL, 0)) != SIZE_MAX) {
        Node *node = &scope->nodes[id];
        if (node->kind == TIMER) kable_timer_cancel(node->timer);
        else if (node->kind == OPERATION && node->active) {
            node->active = 0;
            if (!node->stop(node->operation)) report(scope, RETIRED, id);
        }
    }
}

static void notify_joined(Scope *scope) {
    if (!scope->done || !report(scope, JOINED, 0)) return;
    void (*done)(void *) = scope->done;
    scope->done = NULL;
    done(scope->context);
}

static void deadline_ready(void *context) {
    Scope *scope = context;
    scope->deadline_expired = 1;
    report(scope, CANCEL, 0);
    cancel_operations(scope);
    notify_joined(scope);
}

static void retire_resource(Scope *scope, size_t id) {
    report(scope, RETIRED, id);
    notify_joined(scope);
}

static void deadline_closed(void *context, int fired) {
    (void)fired;
    Scope *scope = context;
    scope->deadline = NULL;
    retire_resource(scope, PARENT_TIMER_ID);
}

static void settle_leaf(Node *node) {
    Scope *scope = node->scope;
    if (report(scope, COMPLETE, node->id)) kable_timer_cancel(scope->deadline);
    cancel_operations(scope);
}

static void timer_ready(void *context) {
    Node *node = context;
    settle_leaf(node);
    notify_joined(node->scope);
}

static void clear_timer(void *context, int fired) {
    (void)fired;
    Node *node = context;
    node->timer = NULL;
    retire_resource(node->scope, node->id);
}

static void operation_done(uint8_t *context) {
    Node *node = (Node *)context;
    node->active = 0;
    settle_leaf(node);
    retire_resource(node->scope, node->id);
}

static void cancel_scope(Scope *scope) {
    report(scope, CANCEL, 0);
    cancel_operations(scope);
    kable_timer_cancel(scope->deadline);
}

void kable_scope_cancel(uint8_t *raw) {
    Scope *scope = (Scope *)raw;
    if (!scope || !scope->driven || scope->invalid_plan || report(scope, JOINED, 0)) return;
    cancel_scope(scope);
    notify_joined(scope);
}

uint64_t kable_now_millis(void) {
    return uv_hrtime() / 1000000;
}

uint8_t kable_scope_budget_expired(uint8_t *raw) {
    Scope *scope = (Scope *)raw;
    if (!scope || !scope->deadline_ms || kable_now_millis() < scope->deadline_ms) return 0;
    scope->deadline_expired = 1;
    return 1;
}

int kable_scope_start(uint8_t *raw, size_t root, uv_loop_t *loop, uint64_t end_ms,
    uint8_t timed, void (*done)(void *), void *context) {
    Scope *scope = (Scope *)raw;
    if (!scope || scope->driven) return 0;
    scope->driven = 1;
    if (timed) scope->deadline_ms = end_ms;
    if (scope->start_error < 0 || scope->invalid_plan) return 0;
    if (!report(scope, BEGIN, root)) {
        scope->invalid_plan = 1;
        return 0;
    }
    uv_update_time(loop);
    uint64_t now = timed ? kable_now_millis() : 0;
    if (timed && end_ms <= now) {
        scope->deadline_expired = 1;
        report(scope, CANCEL, 0);
        return 0;
    }

    scope->done = done;
    scope->context = context;

    if (timed) {
        scope->start_error = kable_timer_start(loop, end_ms - now, deadline_ready, deadline_closed,
            scope, &scope->deadline);
        if (scope->start_error == 0) report(scope, STARTED, PARENT_TIMER_ID);
    }
    for (size_t i = 0; i < scope->count && scope->start_error == 0; i++) {
        Node *node = &scope->nodes[i];
        if (node->kind == TIMER) {
            scope->start_error = kable_timer_start(loop, node->ms, timer_ready,
                clear_timer, node, &node->timer);
            if (scope->start_error == 0) report(scope, STARTED, node->id);
        } else if (node->kind == OPERATION) {
            scope->start_error = node->start(node->operation, (uint8_t *)loop, operation_done, (uint8_t *)node);
            if (scope->start_error == 0) {
                node->active = 1;
                report(scope, STARTED, node->id);
            }
        }
    }
    if (scope->start_error < 0) cancel_scope(scope);
    return !report(scope, JOINED, 0);
}

/* A chain is one operation in its parent's scope. The continuation owns
   each child scope and collects it before returning the next one. */
typedef uint8_t (*ChainAdvance)(uint8_t *, uint8_t, uint8_t **, size_t *);

typedef struct {
    Scope *parent;
    uint64_t host_key;
    uint8_t *state;
    ChainAdvance advance;
    uint8_t *child;
    size_t root;
    uv_loop_t *loop;
    KableTimer *kickoff;
    void (*done)(uint8_t *);
    uint8_t *context;
    uint8_t active;
    uint8_t cancelled;
    uint8_t stopping;
} Chain;

uint8_t *kable_chain_new(uint8_t *parent, uint8_t *state, ChainAdvance advance, uint8_t *child, size_t root) {
    Scope *first = (Scope *)child;
    uint64_t key = first ? first->host_key : 0;
    if (key && !kable_scope_require_host(parent, key)) return NULL;
    Chain *chain = malloc(sizeof *chain);
    if (!chain) {
        kable_scope_fail_allocation(parent);
        return NULL;
    }
    *chain = (Chain){ .parent = (Scope *)parent, .host_key = key, .state = state,
        .advance = advance, .child = child, .root = root };
    return (uint8_t *)chain;
}

static void child_joined(void *context);

static void drive_chain(Chain *chain, uint8_t joined) {
    chain->active = 0;
    while (!joined || chain->advance(chain->state, chain->cancelled, &chain->child, &chain->root)) {
        joined = 1;
        if (chain->cancelled || kable_scope_budget_expired((uint8_t *)chain->parent)) continue;
        Scope *child = (Scope *)chain->child;
        if (child) {
            /* The first child reserves the host before scheduling. Later
               children may reuse that owner after the previous child joins. */
            if (child->host_key) {
                if (child->host_key == chain->host_key && chain->parent->host) {
                    child->host = chain->parent->host;
                } else child->invalid_plan = 1;
            }
            child->deadline_ms = chain->parent->deadline_ms;
        }
        if (kable_scope_start(chain->child, chain->root, chain->loop, 0, 0, child_joined, chain)) {
            chain->active = 1;
            return;
        }
    }
    if (!chain->stopping) chain->done(chain->context);
}

static void child_joined(void *context) {
    drive_chain(context, 1);
}

static void chain_started(void *context, int fired) {
    (void)fired;
    Chain *chain = context;
    chain->kickoff = NULL;
    drive_chain(chain, 0);
}

int32_t kable_chain_start(uint8_t *raw, uint8_t *loop, void (*done)(uint8_t *), uint8_t *context) {
    Chain *chain = (Chain *)raw;
    chain->loop = (uv_loop_t *)loop;
    chain->done = done;
    chain->context = context;
    /* The parent must finish registering active leaves before a child can join. */
    return kable_timer_start(chain->loop, 0, NULL, chain_started, chain, &chain->kickoff);
}

uint8_t kable_chain_stop(uint8_t *raw) {
    Chain *chain = (Chain *)raw;
    chain->cancelled = 1;
    if (chain->kickoff) {
        kable_timer_cancel(chain->kickoff);
        return 1;
    }
    /* A child can join inside cancel. In that case the parent retires this
       operation from stop's return value, without a reentrant callback. */
    chain->stopping = 1;
    kable_scope_cancel(chain->child);
    chain->stopping = 0;
    return chain->active;
}

void kable_chain_free(uint8_t *raw) { free(raw); }

static void require_idle_handle(uv_handle_t *handle, void *context) {
    (void)context;
    if ((uv_is_active(handle) && uv_has_ref(handle)) || uv_is_closing(handle)) abort();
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

static uint8_t runner_run(Runner *runner, Scope *scope, size_t root, uint64_t end_ms, uint8_t timed) {
    if (!scope || scope->driven || scope->invalid_plan || scope->start_error < 0) return 0;

    if (!runner) {
        scope->start_error = UV_ENOMEM;
        return 0;
    }
    if (!runner->attempted) {
        runner->attempted = 1;
        runner->start_error = uv_loop_init(&runner->loop);
    }
    if (runner->start_error < 0) {
        scope->start_error = runner->start_error;
        return 0;
    }

    uv_loop_t *loop = &runner->loop;
    uint64_t *own = runner->current ? &runner->current->deadline : &runner->deadline;
    if (*own && (!timed || *own < end_ms)) { end_ms = *own; timed = 1; }
    if (runner->current) {
        Task *task = runner->current;
        if (kable_scope_start((uint8_t *)scope, root, loop, end_ms, timed, wake_task, task)) {
            task->scope = (uint8_t *)scope;
            /* A cancelled task cancels whatever it starts next. */
            if (task->cancelled && !task->shield) kable_scope_cancel(task->scope);
            park_task(task);
            task->scope = NULL;
        }
        return scope->deadline_expired;
    }
    kable_scope_start((uint8_t *)scope, root, loop, end_ms, timed, NULL, NULL);
    if (uv_run(loop, UV_RUN_DEFAULT) != 0 || report(scope, PENDING, 0)) abort();
    /* Persistent handles may stay registered between runs, but none may still be
       doing work for a joined scope. */
    uv_walk(loop, require_idle_handle, NULL);
    return scope->deadline_expired;
}

static void runner_close(Runner *runner) {
    if (!runner->attempted || runner->start_error != 0) return;
    /* Handles the owner closed finish closing here. A handle still open is a leak. */
    uv_run(&runner->loop, UV_RUN_DEFAULT);
    if (uv_loop_close(&runner->loop) != 0) abort();
}

/* Initializes the loop on first use so a persistent handle can register on it. */
uv_loop_t *kable_runner_loop(uint8_t *raw, int32_t *error) {
    Runner *runner = (Runner *)raw;
    if (!runner) { *error = UV_ENOMEM; return NULL; }
    if (!runner->attempted) {
        runner->attempted = 1;
        runner->start_error = uv_loop_init(&runner->loop);
    }
    *error = runner->start_error;
    return runner->start_error < 0 ? NULL : &runner->loop;
}

uint8_t kable_scope_run(uint8_t *raw, size_t root, uint64_t end_ms, uint8_t timed) {
    Runner runner = {0};
    uint8_t expired = runner_run(&runner, (Scope *)raw, root, end_ms, timed);
    runner_close(&runner);
    return expired;
}

uint8_t *kable_runner_new(void) {
    return (uint8_t *)calloc(1, sizeof(Runner));
}

uint8_t kable_runner_run(uint8_t *raw_runner, uint8_t *raw_scope, size_t root, uint64_t end_ms, uint8_t timed) {
    return runner_run((Runner *)raw_runner, (Scope *)raw_scope, root, end_ms, timed);
}

void kable_runner_free(uint8_t *raw) {
    Runner *runner = (Runner *)raw;
    if (!runner) return;
    runner_close(runner);
    free(runner);
}

int32_t kable_scope_result(uint8_t *raw, size_t id) {
    Scope *scope = (Scope *)raw;
    if (!scope) return UV_ENOMEM;
    if (scope->start_error < 0) return scope->start_error;
    if (scope->invalid_plan) return SCOPE_INVALID_PLAN;
    if (!scope->driven) return SCOPE_NOT_STARTED;
    if (id >= scope->count) return SCOPE_INVALID_RESULT;
    size_t result = report(scope, RESULT, id);
    return result == SIZE_MAX ? SCOPE_INVALID_RESULT : (int32_t)result;
}

void kable_scope_free(uint8_t *raw) {
    Scope *scope = (Scope *)raw;
    if (!scope) return;
    if (report(scope, PENDING, 0)) abort();
    report(scope, DESTROY, 0);
    free(scope->nodes);
    free(scope);
}

/* Runs entry(runner, argument) as a task. It starts when the spawner parks or ends,
   or when wait is called, so spawning never reenters the caller. */
uint8_t *kable_runner_spawn(uint8_t *raw, void (*entry)(uint8_t *, uint8_t *), uint8_t *argument, uint8_t detached) {
    Runner *runner = (Runner *)raw;
    int32_t error;
    if (!kable_runner_loop(raw, &error)) abort();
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
    if (!runner->attempted || runner->start_error < 0) return;
    start_ready(runner);
    while (runner->live) {
        uv_run(&runner->loop, UV_RUN_DEFAULT);
        start_ready(runner);
        if (runner->live && !uv_loop_alive(&runner->loop)) abort();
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
        uv_run(&runner->loop, UV_RUN_ONCE);
        start_ready(runner);
        if (!task->finished && !uv_loop_alive(&runner->loop) && !runner->ready_head) abort();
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

static void drain_wake(uv_timer_t *timer) { (void)timer; }

/* Runs until every task has ended. Tasks still running when the grace period
   is over are cancelled and given time to unwind. */
void kable_runner_drain(uint8_t *raw, uint64_t grace_ms) {
    Runner *runner = (Runner *)raw;
    if (!runner->attempted || runner->start_error < 0) return;
    start_ready(runner);
    uint64_t end = kable_now_millis() + grace_ms;
    uv_timer_t wake;
    uv_timer_init(&runner->loop, &wake);
    uv_timer_start(&wake, drain_wake, grace_ms, 0);
    int swept = 0;
    while (runner->live) {
        if (!swept && kable_now_millis() >= end) {
            swept = 1;
            cancel_every_task(runner);
            start_ready(runner);
            continue;
        }
        uv_run(&runner->loop, UV_RUN_ONCE);
        start_ready(runner);
        if (runner->live && !uv_loop_alive(&runner->loop)) abort();
    }
    uv_timer_stop(&wake);
    uv_close((uv_handle_t *)&wake, NULL);
    uv_run(&runner->loop, UV_RUN_NOWAIT);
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
        if (!uv_loop_alive(&runner->loop) && !runner->ready_head) abort();
        uv_run(&runner->loop, UV_RUN_ONCE);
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
