/* The libuv backend for the runtime. It only records completions: no callback reaches
   runtime state. A completion is an (id, status) pair in a queue the loop thread owns. */
#include <stdint.h>
#include <stdlib.h>
#include <uv.h>

typedef struct { uintptr_t id; int32_t status; } Completion;

typedef struct Timer Timer;
typedef struct {
    uv_loop_t loop;
    Completion *queue;
    size_t head, count, capacity;
    Timer *timers; /* timers still armed, so cancel can find one by id */
    struct Sock *socks;       /* every open socket and listener */
    struct Connect *connects; /* connects still in flight */
    uintptr_t next_serial;
} Uvio;

struct Timer {
    uv_timer_t handle;
    uintptr_t id;
    Uvio *state;
    Timer *next, *prev;
};

static void record(Uvio *state, uintptr_t id, int32_t status) {
    if (state->head + state->count == state->capacity) {
        if (state->head > 0) {
            for (size_t i = 0; i < state->count; i++) state->queue[i] = state->queue[state->head + i];
            state->head = 0;
        } else {
            size_t capacity = state->capacity ? state->capacity * 2 : 16;
            Completion *grown = realloc(state->queue, capacity * sizeof *grown);
            if (!grown) abort();
            state->queue = grown;
            state->capacity = capacity;
        }
    }
    state->queue[state->head + state->count++] = (Completion){ id, status };
}

uint8_t *kable_uvio_open(int32_t *error) {
    Uvio *state = calloc(1, sizeof *state);
    if (!state) { *error = -12; return NULL; }
    int status = uv_loop_init(&state->loop);
    if (status < 0) { free(state); *error = status; return NULL; }
    *error = 0;
    return (uint8_t *)state;
}

static void timer_closed(uv_handle_t *handle) { free(handle->data); }

static void unlink_timer(Timer *timer) {
    if (timer->prev) timer->prev->next = timer->next; else timer->state->timers = timer->next;
    if (timer->next) timer->next->prev = timer->prev;
    timer->next = timer->prev = NULL;
}

static void timer_fired(uv_timer_t *handle) {
    Timer *timer = handle->data;
    record(timer->state, timer->id, 0);
    unlink_timer(timer);
    uv_close((uv_handle_t *)&timer->handle, timer_closed);
}

/* Starts a timer for op `id`; returns 0 or a negative libuv code. */
int32_t kable_uvio_timer(uint8_t *raw, uintptr_t id, uint64_t ms) {
    Uvio *state = (Uvio *)raw;
    Timer *timer = calloc(1, sizeof *timer);
    if (!timer) return -12;
    int status = uv_timer_init(&state->loop, &timer->handle);
    if (status < 0) { free(timer); return status; }
    timer->handle.data = timer;
    timer->id = id;
    timer->state = state;
    status = uv_timer_start(&timer->handle, timer_fired, ms, 0);
    if (status < 0) { uv_close((uv_handle_t *)&timer->handle, timer_closed); return status; }
    timer->next = state->timers;
    if (state->timers) state->timers->prev = timer;
    state->timers = timer;
    return 0;
}


/* ---------------------------------------------------------------- sockets --
   Every operation is submitted with the runtime's op id and completes by `record`ing that id.
   A listener and a connection are both a `Sock`. Nothing here calls the runtime: a cancel is
   synchronous, so once it returns libuv no longer writes into the caller's buffers. */
#include <arpa/inet.h>
#include <string.h>

typedef struct Sock {
    uv_tcp_t tcp;
    Uvio *state;
    uintptr_t serial;  /* the handle the runtime holds: never reused, so a stale one finds nothing */
    struct Sock *next, *prev;
    int closing;
    /* listener */
    int pending;            /* connections the kernel has queued that no accept has taken */
    uintptr_t accept_id;
    uint8_t **accept_out;
    int accepting;
    /* reader */
    uintptr_t read_id;
    char *read_buffer;
    size_t read_len;
    int reading;
} Sock;

typedef struct Connect {
    uv_connect_t request;
    Sock *sock;
    uintptr_t id;
    uint8_t **out;
    int cancelled;
    struct Connect *next, *prev;
} Connect;

typedef struct { uv_write_t request; char *data; uintptr_t id; Uvio *state; } Write;

static Sock *sock_new(Uvio *state) {
    Sock *sock = calloc(1, sizeof *sock);
    if (!sock) return NULL;
    if (uv_tcp_init(&state->loop, &sock->tcp) < 0) { free(sock); return NULL; }
    sock->tcp.data = sock;
    sock->state = state;
    sock->serial = ++state->next_serial;
    sock->next = state->socks;
    if (state->socks) state->socks->prev = sock;
    state->socks = sock;
    return sock;
}

/* Looks a handle up by its serial. A closed or never-issued one is not found. */
static Sock *sock_find(Uvio *state, uintptr_t serial) {
    for (Sock *sock = state->socks; sock; sock = sock->next) {
        if (sock->serial == serial && !sock->closing) return sock;
    }
    return NULL;
}

static void sock_closed(uv_handle_t *handle) {
    Sock *sock = handle->data;
    if (sock->prev) sock->prev->next = sock->next; else sock->state->socks = sock->next;
    if (sock->next) sock->next->prev = sock->prev;
    free(sock);
}

static void sock_close(Sock *sock) {
    if (sock->closing) return;
    sock->closing = 1;
    sock->accepting = 0;
    if (sock->reading) { uv_read_stop((uv_stream_t *)&sock->tcp); sock->reading = 0; }
    uv_close((uv_handle_t *)&sock->tcp, sock_closed);
}

static int accept_now(Sock *listener) {
    Sock *accepted = sock_new(listener->state);
    if (!accepted) return -12;
    int status = uv_accept((uv_stream_t *)&listener->tcp, (uv_stream_t *)&accepted->tcp);
    if (status < 0) { sock_close(accepted); return status; }
    uv_tcp_nodelay(&accepted->tcp, 1);
    *listener->accept_out = (uint8_t *)accepted->serial;
    return 0;
}

static void connection_arrived(uv_stream_t *server, int status) {
    Sock *listener = server->data;
    if (status < 0) return;
    if (listener->accepting) {
        listener->accepting = 0;
        record(listener->state, listener->accept_id, accept_now(listener));
    } else {
        listener->pending++;
    }
}

static int op_listen(Uvio *state, uintptr_t id, uint64_t port, uint8_t **out) {
    Sock *sock = sock_new(state);
    if (!sock) return -12;
    struct sockaddr_in address;
    uv_ip4_addr("127.0.0.1", (int)port, &address);
    int status = uv_tcp_bind(&sock->tcp, (const struct sockaddr *)&address, 0);
    if (status == 0) status = uv_listen((uv_stream_t *)&sock->tcp, 128, connection_arrived);
    if (status < 0) { sock_close(sock); return status; }
    int length = sizeof address;
    uv_tcp_getsockname(&sock->tcp, (struct sockaddr *)&address, &length);
    *out = (uint8_t *)sock->serial;
    record(state, id, ntohs(address.sin_port));
    return 0;
}

static int op_accept(Sock *listener, uintptr_t id, uint8_t **out) {
    listener->accept_out = out;
    if (listener->pending > 0) {
        listener->pending--;
        record(listener->state, id, accept_now(listener));
        return 0;
    }
    listener->accept_id = id;
    listener->accepting = 1;
    return 0;
}

static void connected(uv_connect_t *request, int status) {
    Connect *connect = (Connect *)request;
    Uvio *state = connect->sock->state;
    if (connect->prev) connect->prev->next = connect->next; else state->connects = connect->next;
    if (connect->next) connect->next->prev = connect->prev;
    if (connect->cancelled || status < 0) {
        sock_close(connect->sock);
        if (!connect->cancelled) record(state, connect->id, status);
    } else {
        uv_tcp_nodelay(&connect->sock->tcp, 1);
        *connect->out = (uint8_t *)connect->sock->serial;
        record(state, connect->id, 0);
    }
    free(connect);
}

static int op_connect(Uvio *state, uintptr_t id, uint64_t port, uint8_t **out) {
    Sock *sock = sock_new(state);
    if (!sock) return -12;
    Connect *connect = calloc(1, sizeof *connect);
    if (!connect) { sock_close(sock); return -12; }
    struct sockaddr_in address;
    uv_ip4_addr("127.0.0.1", (int)port, &address);
    int status = uv_tcp_connect(&connect->request, &sock->tcp, (const struct sockaddr *)&address, connected);
    if (status < 0) { free(connect); sock_close(sock); return status; }
    connect->sock = sock;
    connect->id = id;
    connect->out = out;
    connect->next = state->connects;
    if (state->connects) state->connects->prev = connect;
    state->connects = connect;
    return 0;
}

static void read_buffer(uv_handle_t *handle, size_t suggested, uv_buf_t *buffer) {
    Sock *sock = handle->data;
    (void)suggested;
    *buffer = uv_buf_init(sock->read_buffer, (unsigned)sock->read_len);
}

static void read_done(uv_stream_t *stream, ssize_t count, const uv_buf_t *buffer) {
    Sock *sock = stream->data;
    (void)buffer;
    if (count == 0) return;
    uv_read_stop(stream);
    sock->reading = 0;
    record(sock->state, sock->read_id, count == UV_EOF ? 0 : (int32_t)count);
}

static int op_read(Sock *sock, uintptr_t id, uint8_t *buffer, size_t len) {
    if (sock->reading || sock->closing) return -16;
    sock->read_id = id;
    sock->read_buffer = (char *)buffer;
    sock->read_len = len;
    int status = uv_read_start((uv_stream_t *)&sock->tcp, read_buffer, read_done);
    if (status < 0) return status;
    sock->reading = 1;
    return 0;
}

static void write_done(uv_write_t *request, int status) {
    Write *write = (Write *)request;
    record(write->state, write->id, status < 0 ? status : (int32_t)(uintptr_t)request->data);
    free(write->data);
    free(write);
}

/* The bytes are copied, so the caller's buffer is free the moment this returns. */
static int op_write(Sock *sock, uintptr_t id, const uint8_t *bytes, size_t len) {
    if (sock->closing) return -32;
    Write *write = calloc(1, sizeof *write);
    if (!write) return -12;
    write->data = malloc(len ? len : 1);
    if (!write->data) { free(write); return -12; }
    memcpy(write->data, bytes, len);
    write->id = id;
    write->state = sock->state;
    write->request.data = (void *)(uintptr_t)len;
    uv_buf_t buffer = uv_buf_init(write->data, (unsigned)len);
    int status = uv_write(&write->request, (uv_stream_t *)&sock->tcp, &buffer, 1, write_done);
    if (status < 0) { free(write->data); free(write); return status; }
    return 0;
}

static void sock_cancel(Uvio *state, uintptr_t id) {
    for (Sock *sock = state->socks; sock; sock = sock->next) {
        if (sock->accepting && sock->accept_id == id) { sock->accepting = 0; return; }
        if (sock->reading && sock->read_id == id) {
            uv_read_stop((uv_stream_t *)&sock->tcp);
            sock->reading = 0;
            return;
        }
    }
    for (Connect *connect = state->connects; connect; connect = connect->next) {
        if (connect->id == id) { connect->cancelled = 1; return; }
    }
}

/* One entry point for every op. kinds: 1 timer, 2 listen, 3 accept, 4 connect, 5 read, 6 write, 7 close. A handle is a socket's serial, not a pointer.
   Returns 0 when the op was accepted (its completion comes through `record`), or a negative code. */
int32_t kable_uvio_submit(uint8_t *raw, uintptr_t id, uint32_t kind, uint64_t a, uint64_t b,
    uint8_t *handle, uint8_t *buffer, size_t len) {
    Uvio *state = (Uvio *)raw;
    (void)b;
    switch (kind) {
    case 1: return kable_uvio_timer(raw, id, a);
    case 2: return op_listen(state, id, a, (uint8_t **)buffer);
    case 3: { Sock *sock = sock_find(state, (uintptr_t)handle); return sock ? op_accept(sock, id, (uint8_t **)buffer) : -9; }
    case 4: return op_connect(state, id, a, (uint8_t **)buffer);
    case 5: { Sock *sock = sock_find(state, (uintptr_t)handle); return sock ? op_read(sock, id, buffer, len) : -9; }
    case 6: { Sock *sock = sock_find(state, (uintptr_t)handle); return sock ? op_write(sock, id, buffer, len) : -9; }
    case 7: { Sock *sock = sock_find(state, (uintptr_t)handle); if (!sock) return -9; sock_close(sock); record(state, id, 0); return 0; }
    default: return -22;
    }
}

/* Stops whatever is armed for `id`. A completion already recorded stays; the runtime drops it. */
void kable_uvio_cancel(uint8_t *raw, uintptr_t id) {
    Uvio *state = (Uvio *)raw;
    sock_cancel(state, id);
    for (Timer *timer = state->timers; timer; timer = timer->next) {
        if (timer->id == id) {
            unlink_timer(timer);
            uv_timer_stop(&timer->handle);
            uv_close((uv_handle_t *)&timer->handle, timer_closed);
            return;
        }
    }
}

/* Pops the next recorded completion into *out. */
uint8_t kable_uvio_poll(uint8_t *raw, Completion *out) {
    Uvio *state = (Uvio *)raw;
    if (state->count == 0) return 0;
    *out = state->queue[state->head++];
    state->count--;
    return 1;
}

/* Runs the loop once, waiting if `block`. False when nothing is armed. */
uint8_t kable_uvio_turn(uint8_t *raw, uint8_t block) {
    Uvio *state = (Uvio *)raw;
    if (!uv_loop_alive(&state->loop)) return 0;
    uv_run(&state->loop, block ? UV_RUN_ONCE : UV_RUN_NOWAIT);
    return 1;
}

uint64_t kable_uvio_now(uint8_t *raw) { (void)raw; return uv_hrtime() / 1000000; }

static void ignore_close(uv_handle_t *handle) { (void)handle; }
static void close_walked(uv_handle_t *handle, void *arg) {
    (void)arg;
    if (handle->type == UV_TCP) { sock_close(handle->data); return; }
    if (!uv_is_closing(handle)) uv_close(handle, handle->type == UV_TIMER ? timer_closed : ignore_close);
}

void kable_uvio_close(uint8_t *raw) {
    Uvio *state = (Uvio *)raw;
    uv_walk(&state->loop, close_walked, NULL);
    uv_run(&state->loop, UV_RUN_DEFAULT);
    uv_loop_close(&state->loop);
    free(state->queue);
    free(state);
}
