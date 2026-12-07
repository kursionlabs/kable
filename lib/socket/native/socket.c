/* Sockets that live on a runner's loop between plans.
 *
 * Readiness is the loop's job, not the caller's: an operation registers while
 * it runs and leaves nothing active once it retires, so a joined plan can
 * always be collected. Cancelling a read or an accept retires at once. A write
 * cannot be taken back from libuv, so cancelling one closes the socket and
 * waits for the write's own callback. */
#include <arpa/inet.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <uv.h>

enum { READ_SIZE = 16384 };
struct Accept;
struct Drain;

typedef struct {
    uv_tcp_t handle;
    int user_released;
    int handle_closed;
    int closing;
    void (*read_ready)(uint8_t *);
    uint8_t *read_context;
    int32_t read_count;
    size_t read_size;
    struct Accept *waiting; /* listener only */
    int pending;            /* listener only: a connection is queued */
    struct Drain *draining;
    char input[READ_SIZE];
} Endpoint;

typedef struct Accept {
    Endpoint *listener;
    Endpoint *accepted;
    void (*ready)(uint8_t *);
    uint8_t *context;
    uv_timer_t defer;
    int defer_open;  /* the timer is registered on the loop until its close callback runs */
    int orphaned;    /* collected while the timer was still closing: its close callback frees us */
    int cancelled;
    int status;
} Accept;

typedef struct {
    Endpoint *socket;
    uv_write_t request;
    uv_buf_t buffer;
    void (*ready)(uint8_t *);
    uint8_t *context;
    int status;
} Write;

static void maybe_free(Endpoint *endpoint) {
    if (endpoint->user_released && endpoint->handle_closed) free(endpoint);
}

static void endpoint_closed(uv_handle_t *handle) {
    Endpoint *endpoint = handle->data;
    endpoint->handle_closed = 1;
    maybe_free(endpoint);
}

static void close_endpoint(Endpoint *endpoint) {
    if (!endpoint->closing) {
        endpoint->closing = 1;
        uv_close((uv_handle_t *)&endpoint->handle, endpoint_closed);
    }
}

void kable_socket_close(uint8_t *raw) {
    Endpoint *endpoint = (Endpoint *)raw;
    endpoint->user_released = 1;
    close_endpoint(endpoint);
    maybe_free(endpoint);
}

static Endpoint *new_endpoint(uv_loop_t *loop, int32_t *error) {
    Endpoint *endpoint = calloc(1, sizeof *endpoint);
    if (!endpoint) { *error = UV_ENOMEM; return NULL; }
    int status = uv_tcp_init(loop, &endpoint->handle);
    if (status < 0) { free(endpoint); *error = status; return NULL; }
    endpoint->handle.data = endpoint;
    return endpoint;
}

/* ---- reads ---- */

static void allocate_read(uv_handle_t *handle, size_t suggested, uv_buf_t *buffer) {
    (void)suggested;
    Endpoint *endpoint = handle->data;
    *buffer = uv_buf_init(endpoint->input, READ_SIZE);
}

uint8_t kable_socket_stop_read(uint8_t *raw) {
    Endpoint *endpoint = (Endpoint *)raw;
    if (!endpoint->closing) uv_read_stop((uv_stream_t *)&endpoint->handle);
    endpoint->read_ready = NULL;
    return 0;
}

static void read_done(uv_stream_t *stream, ssize_t count, const uv_buf_t *buffer) {
    (void)buffer;
    Endpoint *endpoint = stream->data;
    if (count == 0 || !endpoint->read_ready) return;
    endpoint->read_count = count == UV_EOF ? 0 : (int32_t)count;
    void (*ready)(uint8_t *) = endpoint->read_ready;
    uint8_t *context = endpoint->read_context;
    kable_socket_stop_read((uint8_t *)endpoint);
    ready(context);
}

int32_t kable_socket_start_read(uint8_t *raw, uint8_t *loop, void (*ready)(uint8_t *), uint8_t *context) {
    (void)loop;
    Endpoint *endpoint = (Endpoint *)raw;
    if (endpoint->closing) return UV_ECANCELED;
    if (endpoint->read_ready) return UV_EBUSY;
    int status = uv_read_start((uv_stream_t *)&endpoint->handle, allocate_read, read_done);
    if (status == 0) {
        endpoint->read_ready = ready;
        endpoint->read_context = context;
    }
    return status;
}

/* The bytes are borrowed until the next read. */
int32_t kable_socket_read_result(uint8_t *raw, uint8_t **bytes) {
    Endpoint *endpoint = (Endpoint *)raw;
    *bytes = (uint8_t *)endpoint->input;
    return endpoint->read_count;
}

/* ---- writes ---- */

uint8_t *kable_socket_new_write(uint8_t *raw, uint8_t *bytes, size_t len) {
    static char empty;
    Write *write = calloc(1, sizeof *write);
    if (!write) return NULL;
    write->socket = (Endpoint *)raw;
    if (len > UINT32_MAX) write->status = UV_EINVAL;
    else write->buffer = uv_buf_init(len ? (char *)bytes : &empty, (unsigned int)len);
    return (uint8_t *)write;
}

static void write_done(uv_write_t *request, int status) {
    Write *write = request->data;
    write->status = status;
    write->ready(write->context);
}

int32_t kable_socket_start_write(uint8_t *raw, uint8_t *loop, void (*ready)(uint8_t *), uint8_t *context) {
    (void)loop;
    Write *write = (Write *)raw;
    if (!write) return UV_ENOMEM;
    if (write->status < 0) return write->status;
    if (write->socket->closing) return UV_ECANCELED;
    write->ready = ready;
    write->context = context;
    write->request.data = write;
    return uv_write(&write->request, (uv_stream_t *)&write->socket->handle, &write->buffer, 1, write_done);
}

uint8_t kable_socket_stop_write(uint8_t *raw) {
    close_endpoint(((Write *)raw)->socket);
    return 1;
}

int32_t kable_socket_collect_write(uint8_t *raw) {
    Write *write = (Write *)raw;
    if (!write) return UV_ENOMEM;
    int status = write->status;
    free(write);
    return status;
}

/* ---- lingering close ----
 * Ends the write side, then discards what the peer still sends until it hangs
 * up or `LINGER_LIMIT` bytes have gone by. Closing a socket with unread input
 * resets the connection and can destroy a response the peer has not read yet. */
enum { LINGER_LIMIT = 65536 };

typedef struct Drain {
    Endpoint *socket;
    uv_shutdown_t request;
    size_t seen;
    int reading;
    int done;
    void (*ready)(uint8_t *);
    uint8_t *context;
} Drain;

uint8_t *kable_socket_new_drain(uint8_t *raw) {
    Drain *drain = calloc(1, sizeof *drain);
    if (drain) drain->socket = (Endpoint *)raw;
    return (uint8_t *)drain;
}

static void drain_finish(Drain *drain) {
    if (drain->done) return;
    drain->done = 1;
    drain->socket->draining = NULL;
    drain->ready(drain->context);
}

static void drain_read(uv_stream_t *stream, ssize_t count, const uv_buf_t *buffer) {
    (void)buffer;
    Endpoint *endpoint = stream->data;
    Drain *drain = endpoint->draining;
    if (!drain || count == 0) return;
    if (count > 0) drain->seen += (size_t)count;
    if (count < 0 || drain->seen > LINGER_LIMIT) {
        uv_read_stop(stream);
        drain->reading = 0;
        drain_finish(drain);
    }
}

static void drain_shutdown(uv_shutdown_t *request, int status) {
    Drain *drain = request->data;
    if (status < 0) { drain_finish(drain); return; }
    drain->reading = 1;
    if (uv_read_start((uv_stream_t *)&drain->socket->handle, allocate_read, drain_read) < 0) {
        drain->reading = 0;
        drain_finish(drain);
    }
}

int32_t kable_socket_start_drain(uint8_t *raw, uint8_t *loop, void (*ready)(uint8_t *), uint8_t *context) {
    (void)loop;
    Drain *drain = (Drain *)raw;
    if (!drain) return UV_ENOMEM;
    if (drain->socket->closing) return UV_ECANCELED;
    if (drain->socket->read_ready) return UV_EBUSY;
    drain->ready = ready;
    drain->context = context;
    drain->request.data = drain;
    drain->socket->draining = drain;
    int status = uv_shutdown(&drain->request, (uv_stream_t *)&drain->socket->handle, drain_shutdown);
    if (status < 0) drain->socket->draining = NULL;
    return status;
}

/* Closing the socket retires a drain that is reading at once. One still
 * shutting down finishes through its own callback, which libuv calls on close. */
uint8_t kable_socket_stop_drain(uint8_t *raw) {
    Drain *drain = (Drain *)raw;
    int waiting = !drain->reading && !drain->done;
    drain->socket->draining = NULL;
    close_endpoint(drain->socket);
    return waiting ? 1 : 0;
}

void kable_socket_collect_drain(uint8_t *raw) { free(raw); }

/* ---- listening ---- */

static void finish_accept(Accept *accept) {
    Endpoint *listener = accept->listener;
    listener->waiting = NULL;
    uv_unref((uv_handle_t *)&listener->handle);
    /* A cancelled accept leaves the queued connection queued for the next one. */
    if (accept->cancelled) {
        accept->status = UV_ECANCELED;
        return;
    }
    listener->pending = 0;
    int32_t error = 0;
    Endpoint *socket = new_endpoint(listener->handle.loop, &error);
    if (!socket) { accept->status = error; return; }
    accept->status = uv_accept((uv_stream_t *)&listener->handle, (uv_stream_t *)&socket->handle);
    if (accept->status < 0) { kable_socket_close((uint8_t *)socket); return; }
    accept->accepted = socket;
}

static void connection_arrived(uv_stream_t *stream, int status) {
    Endpoint *listener = stream->data;
    Accept *accept = listener->waiting;
    if (status < 0 || !accept) {
        listener->pending = status == 0;
        if (accept) {
            listener->waiting = NULL;
            uv_unref((uv_handle_t *)&listener->handle);
            accept->status = status;
            accept->ready(accept->context);
        }
        return;
    }
    finish_accept(accept);
    accept->ready(accept->context);
}

uint8_t *kable_listener_open_at(uint8_t *loop, const char *host, uint16_t port, int32_t *error) {
    struct sockaddr_in address;
    *error = uv_ip4_addr(host, port, &address);
    if (*error < 0) return NULL;
    Endpoint *listener = new_endpoint((uv_loop_t *)loop, error);
    if (!listener) return NULL;
    *error = uv_tcp_bind(&listener->handle, (const struct sockaddr *)&address, 0);
    if (*error == 0) *error = uv_listen((uv_stream_t *)&listener->handle, 128, connection_arrived);
    if (*error < 0) { kable_socket_close((uint8_t *)listener); return NULL; }
    /* An idle listener must not keep a run alive; an accept in flight holds it. */
    uv_unref((uv_handle_t *)&listener->handle);
    return (uint8_t *)listener;
}

uint16_t kable_listener_port(uint8_t *raw) {
    Endpoint *listener = (Endpoint *)raw;
    struct sockaddr_in address;
    int len = sizeof address;
    if (uv_tcp_getsockname(&listener->handle, (struct sockaddr *)&address, &len) != 0) return 0;
    return ntohs(address.sin_port);
}

uint8_t *kable_accept_new(uint8_t *raw) {
    Accept *accept = calloc(1, sizeof *accept);
    if (accept) accept->listener = (Endpoint *)raw;
    return (uint8_t *)accept;
}

static void defer_closed(uv_handle_t *handle) {
    Accept *accept = handle->data;
    accept->defer_open = 0;
    if (accept->orphaned) free(accept);
}

static void deferred_accept(uv_timer_t *timer) {
    Accept *accept = timer->data;
    finish_accept(accept);
    uv_close((uv_handle_t *)timer, defer_closed);
    accept->ready(accept->context);
}

int32_t kable_accept_start(uint8_t *raw, uint8_t *loop, void (*ready)(uint8_t *), uint8_t *context) {
    Accept *accept = (Accept *)raw;
    if (!accept) return UV_ENOMEM;
    Endpoint *listener = accept->listener;
    if (listener->closing) return UV_ECANCELED;
    if (listener->waiting) return UV_EBUSY;
    accept->ready = ready;
    accept->context = context;
    uv_ref((uv_handle_t *)&listener->handle);
    if (!listener->pending) {
        listener->waiting = accept;
        return 0;
    }
    /* A queued connection still completes on the loop, not inside start. */
    int status = uv_timer_init((uv_loop_t *)loop, &accept->defer);
    if (status < 0) { uv_unref((uv_handle_t *)&listener->handle); return status; }
    accept->defer.data = accept;
    accept->defer_open = 1;
    listener->waiting = accept;
    status = uv_timer_start(&accept->defer, deferred_accept, 0, 0);
    if (status < 0) {
        listener->waiting = NULL;
        uv_unref((uv_handle_t *)&listener->handle);
        uv_close((uv_handle_t *)&accept->defer, defer_closed);
    }
    return status;
}

uint8_t kable_accept_stop(uint8_t *raw) {
    Accept *accept = (Accept *)raw;
    Endpoint *listener = accept->listener;
    if (listener->waiting == accept && !uv_is_active((uv_handle_t *)&accept->defer)) {
        listener->waiting = NULL;
        uv_unref((uv_handle_t *)&listener->handle);
        return 0;
    }
    /* The deferred completion still runs; it reports the cancellation. */
    accept->cancelled = 1;
    return 1;
}

/* Returns the connection on success; the caller owns it. */
int32_t kable_accept_collect(uint8_t *raw, uint8_t **socket) {
    Accept *accept = (Accept *)raw;
    if (!accept) return UV_ENOMEM;
    int status = accept->status;
    *socket = (uint8_t *)accept->accepted;
    /* The deferral timer's handle lives in the request, so it outlives collection until it closes. */
    if (accept->defer_open) accept->orphaned = 1; else free(accept);
    return status;
}

/* ---- outbound connections ----
   The endpoint is made when the connect starts, because only then is the loop
   known. Cancelling closes it, and libuv reports the connect as cancelled. */

typedef struct {
    char *host;
    uint16_t port;
    Endpoint *socket;
    uv_connect_t request;
    void (*ready)(uint8_t *);
    uint8_t *context;
    int status;
} Connect;

uint8_t *kable_connect_new(const char *host, uint16_t port) {
    Connect *connect = calloc(1, sizeof *connect);
    if (!connect) return NULL;
    size_t length = strlen(host) + 1;
    connect->host = malloc(length);
    if (!connect->host) { free(connect); return NULL; }
    memcpy(connect->host, host, length);
    connect->port = port;
    return (uint8_t *)connect;
}

static void connected(uv_connect_t *request, int status) {
    Connect *connect = request->data;
    connect->status = status;
    connect->ready(connect->context);
}

int32_t kable_connect_start(uint8_t *raw, uint8_t *loop, void (*ready)(uint8_t *), uint8_t *context) {
    Connect *connect = (Connect *)raw;
    if (!connect) return UV_ENOMEM;
    struct sockaddr_in address;
    int status = uv_ip4_addr(connect->host, connect->port, &address);
    if (status < 0) return status;
    int32_t error = 0;
    connect->socket = new_endpoint((uv_loop_t *)loop, &error);
    if (!connect->socket) return error;
    connect->ready = ready;
    connect->context = context;
    connect->request.data = connect;
    status = uv_tcp_connect(&connect->request, &connect->socket->handle, (const struct sockaddr *)&address, connected);
    if (status < 0) {
        kable_socket_close((uint8_t *)connect->socket);
        connect->socket = NULL;
    }
    return status;
}

uint8_t kable_connect_stop(uint8_t *raw) {
    Connect *connect = (Connect *)raw;
    close_endpoint(connect->socket);
    return 1;
}

/* Returns the connected socket, or a negative error; frees the request. */
int32_t kable_connect_collect(uint8_t *raw, uint8_t **socket) {
    Connect *connect = (Connect *)raw;
    *socket = NULL;
    if (!connect) return UV_ENOMEM;
    int status = connect->status;
    if (connect->socket) {
        if (status < 0) kable_socket_close((uint8_t *)connect->socket);
        else *socket = (uint8_t *)connect->socket;
    }
    free(connect->host);
    free(connect);
    return status;
}

/* ---- termination ---- */

#include <signal.h>

typedef struct {
    uv_signal_t interrupt;
    uv_signal_t terminate;
    void (*ready)(uint8_t *);
    uint8_t *context;
    int closing;
    int open_handles;
    int failed;   /* start failed: the handles are closing and nothing waits for ready */
    int orphaned; /* freed while they were closing: the last close frees it */
} Termination;

uint8_t *kable_termination_new(void) { return calloc(1, sizeof(Termination)); }

static void termination_closed(uv_handle_t *handle) {
    Termination *wait = handle->data;
    if (--wait->open_handles != 0) return;
    if (!wait->failed) wait->ready(wait->context);
    else if (wait->orphaned) free(wait);
}

/* Retires once both handles have closed, so the callback still runs. */
static void close_termination(Termination *wait) {
    if (wait->closing) return;
    wait->closing = 1;
    uv_close((uv_handle_t *)&wait->interrupt, termination_closed);
    uv_close((uv_handle_t *)&wait->terminate, termination_closed);
}

static void termination_signal(uv_signal_t *signal, int signum) {
    (void)signum;
    close_termination(signal->data);
}

int32_t kable_termination_start(uint8_t *raw, uint8_t *loop, void (*ready)(uint8_t *), uint8_t *context) {
    Termination *wait = (Termination *)raw;
    if (!wait) return UV_ENOMEM;
    wait->ready = ready;
    wait->context = context;
    int status = uv_signal_init((uv_loop_t *)loop, &wait->interrupt);
    if (status < 0) return status;
    wait->interrupt.data = wait;
    wait->open_handles = 1;
    status = uv_signal_init((uv_loop_t *)loop, &wait->terminate);
    if (status == 0) {
        wait->terminate.data = wait;
        wait->open_handles = 2;
        status = uv_signal_start(&wait->interrupt, termination_signal, SIGINT);
        if (status == 0) status = uv_signal_start(&wait->terminate, termination_signal, SIGTERM);
    }
    if (status < 0) {
        /* Nothing will call ready for a failed start; close what opened and report. */
        wait->failed = 1;
        wait->closing = 1;
        uv_close((uv_handle_t *)&wait->interrupt, termination_closed);
        if (wait->open_handles == 2) uv_close((uv_handle_t *)&wait->terminate, termination_closed);
    }
    return status;
}

uint8_t kable_termination_stop(uint8_t *raw) {
    close_termination((Termination *)raw);
    return 1;
}

void kable_termination_free(uint8_t *raw) {
    Termination *wait = (Termination *)raw;
    if (wait && wait->failed && wait->open_handles > 0) { wait->orphaned = 1; return; }
    free(raw);
}
