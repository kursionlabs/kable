#include "scope.h"

#include <errno.h>
#include <stdlib.h>

#define KABLE_ENOMEM (-ENOMEM)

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

static void cancel_timer(Scope *scope, uint8_t *timer);

typedef struct {
    Scope *scope;
    uint8_t *timer;
    uint8_t *operation;
    KableOperationStart start;
    KableOperationStop stop;
    int active;
    size_t id;
    uint64_t ms;
    int kind;
} Node;

struct Scope {
    uint8_t *deadline;
    void (*done)(void *);
    void *context;
    Node *nodes;
    size_t count;
    size_t capacity;
    uint8_t *policy;
    policy_add_leaf add_leaf;
    policy_add_pair add_pair;
    policy_event event;
    uint64_t deadline_ms;
    KableTimerStart timer_start;
    KableTimerCancel timer_cancel;
    int start_error;
    int invalid_plan;
    int driven;
    uint8_t deadline_expired;
};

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
            scope->start_error = KABLE_ENOMEM;
            return 0;
        }
        size_t capacity = scope->capacity ? scope->capacity * 2 : 8;
        Node *nodes = realloc(scope->nodes, capacity * sizeof *nodes);
        if (!nodes) {
            scope->start_error = KABLE_ENOMEM;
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
        scope->start_error = KABLE_ENOMEM;
    }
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
        if (node->kind == TIMER) cancel_timer(scope, node->timer);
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

static void cancel_timer(Scope *scope, uint8_t *timer) {
    if (timer) scope->timer_cancel(timer);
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
    if (report(scope, COMPLETE, node->id)) cancel_timer(scope, scope->deadline);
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
    cancel_timer(scope, scope->deadline);
}

void kable_scope_cancel(uint8_t *raw) {
    Scope *scope = (Scope *)raw;
    if (!scope || !scope->driven || scope->invalid_plan || report(scope, JOINED, 0)) return;
    cancel_scope(scope);
    notify_joined(scope);
}

int kable_scope_start(uint8_t *raw, size_t root, uint8_t *native, KableTimerStart timer_start,
    KableTimerCancel timer_cancel, uint64_t now, uint64_t end_ms, uint8_t timed,
    void (*done)(void *), void *context) {
    Scope *scope = (Scope *)raw;
    if (!scope || scope->driven) return 0;
    scope->driven = 1;
    if (timed) scope->deadline_ms = end_ms;
    if (scope->start_error < 0 || scope->invalid_plan) return 0;
    if (!report(scope, BEGIN, root)) {
        scope->invalid_plan = 1;
        return 0;
    }
    scope->timer_start = timer_start;
    scope->timer_cancel = timer_cancel;
    if (timed && end_ms <= now) {
        scope->deadline_expired = 1;
        report(scope, CANCEL, 0);
        return 0;
    }

    scope->done = done;
    scope->context = context;

    if (timed) {
        scope->start_error = scope->timer_start(native, end_ms - now, deadline_ready, deadline_closed,
            scope, &scope->deadline);
        if (scope->start_error == 0) report(scope, STARTED, PARENT_TIMER_ID);
    }
    for (size_t i = 0; i < scope->count && scope->start_error == 0; i++) {
        Node *node = &scope->nodes[i];
        if (node->kind == TIMER) {
            scope->start_error = scope->timer_start(native, node->ms, timer_ready,
                clear_timer, node, &node->timer);
            if (scope->start_error == 0) report(scope, STARTED, node->id);
        } else if (node->kind == OPERATION) {
            scope->start_error = node->start(node->operation, native, operation_done, (uint8_t *)node);
            if (scope->start_error == 0) {
                node->active = 1;
                report(scope, STARTED, node->id);
            }
        }
    }
    if (scope->start_error < 0) cancel_scope(scope);
    return !report(scope, JOINED, 0);
}

int32_t kable_scope_result(uint8_t *raw, size_t id) {
    Scope *scope = (Scope *)raw;
    if (!scope) return KABLE_ENOMEM;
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


/* ---- hooks for the scheduler ---- */

int kable_scope_startable(uint8_t *raw) {
    Scope *scope = (Scope *)raw;
    return scope && !scope->driven && !scope->invalid_plan && scope->start_error >= 0;
}

void kable_scope_fail(uint8_t *raw, int32_t error) { ((Scope *)raw)->start_error = error; }

uint8_t kable_scope_expired(uint8_t *raw) { return ((Scope *)raw)->deadline_expired; }

uint8_t kable_scope_joined(uint8_t *raw) { return report((Scope *)raw, JOINED, 0) != 0; }

/* Aborts if the scope still has work in flight. */
void kable_scope_require_joined(uint8_t *raw) {
    if (report((Scope *)raw, PENDING, 0)) abort();
}
