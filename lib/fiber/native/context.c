#define _GNU_SOURCE
/* The only native code of the scheduler: a stack and the switch between it and its
   caller. Everything else about tasks (queues, cancellation, deadlines) is Kursal. */
#include <stdint.h>
#include <stdlib.h>
#include <sys/mman.h>
#include <ucontext.h>

/* The default stack, and the guard below it. A stack that runs into the guard faults at once; the
   guard is 64 KiB so a frame of up to that size cannot step over it into another mapping. A frame
   larger than the guard still can, which is why `spawn_sized` exists for code with big frames. */
enum { STACK = 256 * 1024, GUARD = 64 * 1024, PAGE = 4096 };

typedef struct {
    ucontext_t context;
    ucontext_t *caller;
    void *stack;
    size_t size;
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
uint8_t *kable_ctx_new(void (*entry)(uint8_t *), uint8_t *argument, size_t size) {
    if (size == 0) size = STACK;
    if (size < GUARD + 4 * PAGE) size = GUARD + 4 * PAGE;
    size = (size + PAGE - 1) / PAGE * PAGE;
    Context *context = calloc(1, sizeof *context);
    if (!context) abort();
    context->stack = mmap(NULL, size, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_STACK, -1, 0);
    if (context->stack == MAP_FAILED) abort();
    context->size = size;
    if (mprotect(context->stack, GUARD, PROT_NONE) != 0) abort();
    context->entry = entry;
    context->argument = argument;
    getcontext(&context->context);
    context->context.uc_stack.ss_sp = context->stack;
    context->context.uc_stack.ss_size = size;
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
    munmap(context->stack, context->size);
    free(context);
}
