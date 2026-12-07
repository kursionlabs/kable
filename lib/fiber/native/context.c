#define _GNU_SOURCE
/* The only native code of the scheduler: a stack and the switch between it and its
   caller. Everything else about tasks (queues, cancellation, deadlines) is Kursal. */
#include <stdint.h>
#include <stdlib.h>
#include <sys/mman.h>
#include <ucontext.h>

enum { STACK = 256 * 1024 };

typedef struct {
    ucontext_t context;
    ucontext_t *caller;
    void *stack;
    void (*entry)(uint8_t *);
    uint8_t *argument;
} Context;

static _Thread_local Context *starting;

static void trampoline(void) {
    Context *context = starting;
    context->entry(context->argument);
    setcontext(context->caller);
}

/* A context that will run entry(argument) on its own stack once resumed. */
uint8_t *kable_ctx_new(void (*entry)(uint8_t *), uint8_t *argument) {
    Context *context = calloc(1, sizeof *context);
    if (!context) abort();
    context->stack = mmap(NULL, STACK, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_STACK, -1, 0);
    if (context->stack == MAP_FAILED) abort();
    mprotect(context->stack, 4096, PROT_NONE);
    context->entry = entry;
    context->argument = argument;
    getcontext(&context->context);
    context->context.uc_stack.ss_sp = context->stack;
    context->context.uc_stack.ss_size = STACK;
    context->context.uc_link = NULL;
    makecontext(&context->context, trampoline, 0);
    return (uint8_t *)context;
}

/* Runs the context until it parks or its entry returns. */
void kable_ctx_resume(uint8_t *raw) {
    Context *context = (Context *)raw;
    ucontext_t here;
    context->caller = &here;
    starting = context;
    swapcontext(&here, &context->context);
}

/* From inside the context: returns to whoever resumed it. */
void kable_ctx_park(uint8_t *raw) {
    Context *context = (Context *)raw;
    swapcontext(&context->context, context->caller);
}

/* Releases the stack of a context that has ended. */
void kable_ctx_free(uint8_t *raw) {
    Context *context = (Context *)raw;
    munmap(context->stack, STACK);
    free(context);
}
