/* The libuv backend for the runtime. It only records completions: no callback reaches
   runtime state. A completion is an (id, status) pair in a queue the loop thread owns. */
#include <stdint.h>
#include <stdlib.h>
#include <uv.h>

typedef struct { uintptr_t id; int32_t status; uintptr_t value; } Completion;

typedef struct Timer Timer;
typedef struct {
    uv_loop_t loop;
    Completion *queue;
    size_t head, count, capacity;
    Timer *timers; /* timers still armed, so cancel can find one by id */
    struct Sock *socks;       /* every open socket and listener */
    struct Connect *connects; /* connects still in flight */
    uintptr_t next_serial;
    struct Work *works;   /* file work on the thread pool */
    struct Sig *sigs;     /* termination waits */
} Uvio;

struct Timer {
    uv_timer_t handle;
    uintptr_t id;
    Uvio *state;
    Timer *next, *prev;
};

static void record_value(Uvio *state, uintptr_t id, int32_t status, uintptr_t value) {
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
    state->queue[state->head + state->count++] = (Completion){ id, status, value };
}

static void record(Uvio *state, uintptr_t id, int32_t status) { record_value(state, id, status, 0); }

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

static int accept_now(Sock *listener, uintptr_t *value) {
    Sock *accepted = sock_new(listener->state);
    if (!accepted) return -12;
    int status = uv_accept((uv_stream_t *)&listener->tcp, (uv_stream_t *)&accepted->tcp);
    if (status < 0) { sock_close(accepted); return status; }
    uv_tcp_nodelay(&accepted->tcp, 1);
    *value = accepted->serial;
    return 0;
}

static void connection_arrived(uv_stream_t *server, int status) {
    Sock *listener = server->data;
    if (status < 0) return;
    if (listener->accepting) {
        listener->accepting = 0;
        uintptr_t value = 0;
        int status = accept_now(listener, &value);
        record_value(listener->state, listener->accept_id, status, value);
    } else {
        listener->pending++;
    }
}

/* `address` has bit 32 set when the caller names one (IPv4, host order in the low 32 bits); otherwise loopback. */
static int op_listen(Uvio *state, uintptr_t id, uint64_t port, uint64_t address_bits) {
    Sock *sock = sock_new(state);
    if (!sock) return -12;
    struct sockaddr_in address;
    uv_ip4_addr("127.0.0.1", (int)port, &address);
    if (address_bits >> 32) address.sin_addr.s_addr = htonl((uint32_t)address_bits);
    int status = uv_tcp_bind(&sock->tcp, (const struct sockaddr *)&address, 0);
    if (status == 0) status = uv_listen((uv_stream_t *)&sock->tcp, 128, connection_arrived);
    if (status < 0) { sock_close(sock); return status; }
    int length = sizeof address;
    uv_tcp_getsockname(&sock->tcp, (struct sockaddr *)&address, &length);
    record_value(state, id, ntohs(address.sin_port), sock->serial);
    return 0;
}

static int op_accept(Sock *listener, uintptr_t id) {
    if (listener->pending > 0) {
        listener->pending--;
        uintptr_t value = 0;
        int status = accept_now(listener, &value);
        record_value(listener->state, id, status, value);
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
        record_value(state, connect->id, 0, connect->sock->serial);
    }
    free(connect);
}

static int op_connect(Uvio *state, uintptr_t id, uint64_t port) {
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

/* Half-closes: the peer reads what was written, then end of stream. Not armed on a handle, so a
   cancel leaves it to finish and the runtime drops its completion. */
typedef struct { uv_shutdown_t request; uintptr_t id; Uvio *state; } Shut;

static void shut_done(uv_shutdown_t *request, int status) {
    Shut *shut = (Shut *)request;
    record(shut->state, shut->id, status < 0 ? status : 0);
    free(shut);
}

static int op_shutdown(Sock *sock, uintptr_t id) {
    if (sock->closing) return -32;
    Shut *shut = calloc(1, sizeof *shut);
    if (!shut) return -12;
    shut->id = id;
    shut->state = sock->state;
    int status = uv_shutdown(&shut->request, (uv_stream_t *)&sock->tcp, shut_done);
    if (status < 0) { free(shut); return status; }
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


/* ------------------------------------------------------------------ files --
   File work runs on libuv's thread pool. The pool never touches the caller's memory: a read goes
   into a temporary that is copied out on the loop thread, only if the op was not cancelled meanwhile,
   and a write copies its bytes at submit. So a cancel is synchronous for the caller's buffers. */
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <sys/stat.h>
#include <unistd.h>
#if defined(__linux__) && __has_include(<linux/openat2.h>)
#include <linux/openat2.h>
#include <sys/syscall.h>
#endif

enum { FILE_OPEN = 9, FILE_SIZE = 10, FILE_READ = 11, FILE_WRITE = 12, FILE_CLOSE = 13 };
/* open modes: read, read beneath the working directory, create, create beneath it */
enum { OPEN_READ, OPEN_READ_BENEATH, OPEN_CREATE, OPEN_CREATE_BENEATH };

typedef struct Work {
    uv_work_t request;
    Uvio *state;
    uintptr_t id;
    int kind, mode, fd;
    uint64_t offset;
    char *path;
    uint8_t *data;     /* a read's temporary, or a write's copy */
    size_t len;
    uint8_t *target;   /* where the caller wants a read's bytes */
    int status;
    int cancelled;
    int close_after;   /* the file was closed while this work ran: the last such work closes the fd */
    struct Work *next, *prev;
} Work;

static int open_path(Work *work) {
    int flags = O_RDONLY | O_CLOEXEC | O_NONBLOCK;
    if (work->mode == OPEN_READ) return open(work->path, flags);
    if (work->mode == OPEN_CREATE) return open(work->path, O_RDWR | O_CLOEXEC | O_CREAT | O_EXCL, 0666);
#ifdef SYS_openat2
    struct open_how how = { .flags = flags, .resolve = RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS };
    if (work->mode == OPEN_CREATE_BENEATH) {
        how.flags = O_RDWR | O_CLOEXEC | O_CREAT | O_EXCL;
        how.mode = 0666;
    }
    return (int)syscall(SYS_openat2, AT_FDCWD, work->path, &how, sizeof how);
#else
    errno = ENOSYS;
    return -1;
#endif
}

static void work_run(uv_work_t *request) {
    Work *work = request->data;
    if (__atomic_load_n(&work->cancelled, __ATOMIC_ACQUIRE)) { work->status = UV_ECANCELED; return; }
    if (work->kind == FILE_OPEN) {
        /* Reject anything but a regular file before a read could block on it. */
        int fd = open_path(work);
        if (fd < 0) { work->status = uv_translate_sys_error(errno); return; }
        struct stat info;
        if (fstat(fd, &info) != 0 || !S_ISREG(info.st_mode)) {
            work->status = fstat(fd, &info) != 0 ? uv_translate_sys_error(errno) : UV_EINVAL;
            close(fd);
            return;
        }
        work->status = fd;
    } else if (work->kind == FILE_READ) {
        ssize_t count;
        do count = pread(work->fd, work->data, work->len, (off_t)work->offset); while (count < 0 && errno == EINTR);
        work->status = count < 0 ? uv_translate_sys_error(errno) : (int)count;
    } else {
        size_t done = 0;
        work->status = 0;
        while (done < work->len) {
            /* A cancelled write stops between chunks: what already reached the file stays. */
            if (__atomic_load_n(&work->cancelled, __ATOMIC_ACQUIRE)) { work->status = UV_ECANCELED; break; }
            ssize_t count = pwrite(work->fd, work->data + done, work->len - done, (off_t)(work->offset + done));
            if (count < 0 && errno == EINTR) continue;
            if (count < 0) { work->status = uv_translate_sys_error(errno); break; }
            if (count == 0) { work->status = UV_EIO; break; }
            done += (size_t)count;
        }
        if (work->status == 0) work->status = (int)work->len;
    }
}

static void work_done(uv_work_t *request, int status) {
    Work *work = request->data;
    Uvio *state = work->state;
    if (work->prev) work->prev->next = work->next; else state->works = work->next;
    if (work->next) work->next->prev = work->prev;
    if (status < 0) work->status = status;
    if (work->close_after) {
        int busy = 0;
        for (Work *other = state->works; other; other = other->next) if (other->fd == work->fd) busy = 1;
        if (!busy) close(work->fd);
    }
    if (work->cancelled) {
        if (work->kind == FILE_OPEN && work->status >= 0) close(work->status);
    } else {
        if (work->kind == FILE_READ && work->status > 0) memcpy(work->target, work->data, (size_t)work->status);
        record(state, work->id, work->status);
    }
    free(work->path);
    free(work->data);
    free(work);
}

static int work_submit(Uvio *state, uintptr_t id, int kind, int mode, int fd, uint64_t offset,
    const uint8_t *bytes, size_t len, uint8_t *target) {
    Work *work = calloc(1, sizeof *work);
    if (!work) return -12;
    work->state = state; work->id = id; work->kind = kind; work->mode = mode; work->fd = fd;
    work->offset = offset; work->len = len; work->target = target;
    if (kind == FILE_OPEN) {
        if (!len || bytes[len - 1] != 0 || memchr(bytes, 0, len - 1)) { free(work); return UV_EINVAL; }
        work->path = malloc(len);
        if (work->path) memcpy(work->path, bytes, len);
    } else if (kind == FILE_WRITE) {
        work->data = malloc(len ? len : 1);
        if (work->data) memcpy(work->data, bytes, len);
    } else {
        work->data = malloc(len ? len : 1);
    }
    if ((kind == FILE_OPEN && !work->path) || (kind != FILE_OPEN && !work->data)) {
        free(work->path); free(work->data); free(work);
        return -12;
    }
    work->request.data = work;
    int status = uv_queue_work(&state->loop, &work->request, work_run, work_done);
    if (status < 0) { free(work->path); free(work->data); free(work); return status; }
    work->next = state->works;
    if (state->works) state->works->prev = work;
    state->works = work;
    return 0;
}

/* Closes a file now, unless work on the pool still uses it: then the last of that work closes it, so
   a descriptor is never closed (and reused) under a running read. Reports whether it closed now. */
static int file_close(Uvio *state, int fd) {
    int busy = 0;
    for (Work *work = state->works; work; work = work->next) {
        if (work->fd == fd && (work->kind == FILE_READ || work->kind == FILE_WRITE)) { work->close_after = 1; busy = 1; }
    }
    if (busy) return 0;
    return close(fd) == 0 ? 0 : uv_translate_sys_error(errno);
}

static void work_cancel(Uvio *state, uintptr_t id) {
    for (Work *work = state->works; work; work = work->next) {
        if (work->id == id) { __atomic_store_n(&work->cancelled, 1, __ATOMIC_RELEASE); uv_cancel((uv_req_t *)&work->request); return; }
    }
}

/* ----------------------------------------------------------------- signals --
   Waits for SIGINT or SIGTERM. The completion's status is the signal number. */
#include <signal.h>

typedef struct Sig {
    uv_signal_t interrupt, terminate;
    Uvio *state;
    uintptr_t id;
    int open_handles;
    int closing;
    struct Sig *next, *prev;
} Sig;

static void sig_closed(uv_handle_t *handle) {
    Sig *sig = handle->data;
    if (--sig->open_handles != 0) return;
    if (sig->prev) sig->prev->next = sig->next; else sig->state->sigs = sig->next;
    if (sig->next) sig->next->prev = sig->prev;
    free(sig);
}

static void sig_close(Sig *sig) {
    if (sig->closing) return;
    sig->closing = 1;
    uv_close((uv_handle_t *)&sig->interrupt, sig_closed);
    uv_close((uv_handle_t *)&sig->terminate, sig_closed);
}

static void sig_fired(uv_signal_t *handle, int signum) {
    Sig *sig = handle->data;
    if (sig->closing) return;
    record(sig->state, sig->id, signum);
    sig_close(sig);
}

static int op_signals(Uvio *state, uintptr_t id) {
    Sig *sig = calloc(1, sizeof *sig);
    if (!sig) return -12;
    sig->state = state;
    sig->id = id;
    int status = uv_signal_init(&state->loop, &sig->interrupt);
    if (status < 0) { free(sig); return status; }
    sig->interrupt.data = sig;
    sig->open_handles = 1;
    status = uv_signal_init(&state->loop, &sig->terminate);
    if (status == 0) {
        sig->terminate.data = sig;
        sig->open_handles = 2;
        status = uv_signal_start(&sig->interrupt, sig_fired, SIGINT);
        if (status == 0) status = uv_signal_start(&sig->terminate, sig_fired, SIGTERM);
    }
    sig->next = state->sigs;
    if (state->sigs) state->sigs->prev = sig;
    state->sigs = sig;
    if (status < 0) { sig_close(sig); return status; }
    return 0;
}

static void sig_cancel(Uvio *state, uintptr_t id) {
    for (Sig *sig = state->sigs; sig; sig = sig->next) {
        if (sig->id == id && !sig->closing) { sig_close(sig); return; }
    }
}

/* One entry point for every op. kinds: 1 timer, 2 listen, 3 accept, 4 connect, 5 read, 6 write, 7 close, 8 signals, 9-13 files, 14 shutdown. A handle is a socket's serial, not a pointer.
   Returns 0 when the op was accepted (its completion comes through `record`), or a negative code. */
int32_t kable_uvio_submit(uint8_t *raw, uintptr_t id, uint32_t kind, uint64_t a, uint64_t b,
    uint64_t handle, uint8_t *buffer, size_t len) {
    Uvio *state = (Uvio *)raw;
    (void)b;
    switch (kind) {
    case 1: return kable_uvio_timer(raw, id, a);
    case 2: return op_listen(state, id, a, (uint64_t)(uintptr_t)handle);
    case 3: { Sock *sock = sock_find(state, (uintptr_t)handle); return sock ? op_accept(sock, id) : -9; }
    case 4: return op_connect(state, id, a);
    case 5: { Sock *sock = sock_find(state, (uintptr_t)handle); return sock ? op_read(sock, id, buffer, len) : -9; }
    case 6: { Sock *sock = sock_find(state, (uintptr_t)handle); return sock ? op_write(sock, id, buffer, len) : -9; }
    case 8: return op_signals(state, id);
    case 14: { Sock *sock = sock_find(state, (uintptr_t)handle); return sock ? op_shutdown(sock, id) : -9; }
    case FILE_OPEN: return work_submit(state, id, FILE_OPEN, (int)a, -1, 0, buffer, len, NULL);
    case FILE_SIZE: {
        struct stat info;
        if (fstat((int)(uintptr_t)handle, &info) != 0) return uv_translate_sys_error(errno);
        record_value(state, id, 0, (uintptr_t)info.st_size);
        return 0;
    }
    case FILE_READ: return work_submit(state, id, FILE_READ, 0, (int)(uintptr_t)handle, a, NULL, len, buffer);
    case FILE_WRITE: return work_submit(state, id, FILE_WRITE, 0, (int)(uintptr_t)handle, a, buffer, len, NULL);
    case FILE_CLOSE: {
        int status = file_close(state, (int)(uintptr_t)handle);
        record(state, id, status);
        return 0;
    }
    case 7: { Sock *sock = sock_find(state, (uintptr_t)handle); if (!sock) return -9; sock_close(sock); record(state, id, 0); return 0; }
    default: return -22;
    }
}

/* Stops whatever is armed for `id`. A completion already recorded stays; the runtime drops it. */
void kable_uvio_cancel(uint8_t *raw, uintptr_t id) {
    Uvio *state = (Uvio *)raw;
    sock_cancel(state, id);
    work_cancel(state, id);
    sig_cancel(state, id);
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
    if (handle->type == UV_SIGNAL) { sig_close(handle->data); return; }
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
