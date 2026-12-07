/* A simulated event source: virtual time and nothing else. Time moves only when
   the runtime has nothing left to do but wait, and then it jumps straight to the
   next timer, so waits cost nothing and runs are deterministic. It mirrors the
   libuv backend's ordering: a timer's ready runs when it fires, and its closed
   runs later in the same round, as a closing handle's callback does. */
#include <stdint.h>
#include <stdlib.h>
#include <pthread.h>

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
    struct Job *jobs_head;
    struct Job *jobs_tail;
    struct Endpoint *listeners;
    uint16_t next_port;
    struct SignalWait *signals;
    int terminated;
    struct SimFile *files;
    struct Endpoint *endpoints; /* every live endpoint, so close can release what the program left */
    pthread_mutex_t lock;       /* guards the job queue: post is callable from any thread */
    pthread_cond_t posted;
    int held;                   /* external event sources that can still post */
};

/* Completions of simulated I/O are posted here and delivered by the next turn. */
typedef struct Job {
    void (*run)(uint8_t *);
    uint8_t *arg;
    struct Job *next;
} Job;

static void post(Sim *sim, void (*run)(uint8_t *), uint8_t *arg) {
    Job *job = calloc(1, sizeof *job);
    if (!job) abort();
    job->run = run;
    job->arg = arg;
    pthread_mutex_lock(&sim->lock);
    if (sim->jobs_tail) sim->jobs_tail->next = job; else sim->jobs_head = job;
    sim->jobs_tail = job;
    pthread_cond_signal(&sim->posted);
    pthread_mutex_unlock(&sim->lock);
}

static int jobs_pending(Sim *sim) {
    pthread_mutex_lock(&sim->lock);
    int pending = sim->jobs_head != NULL;
    pthread_mutex_unlock(&sim->lock);
    return pending;
}

static void run_jobs(Sim *sim) {
    for (;;) {
        pthread_mutex_lock(&sim->lock);
        Job *job = sim->jobs_head;
        if (job) {
            sim->jobs_head = job->next;
            if (!sim->jobs_head) sim->jobs_tail = NULL;
        }
        pthread_mutex_unlock(&sim->lock);
        if (!job) return;
        void (*run)(uint8_t *) = job->run;
        uint8_t *arg = job->arg;
        free(job);
        run(arg);
    }
}

uint8_t *kable_sim_open(void) {
    Sim *sim = calloc(1, sizeof *sim);
    if (!sim) abort();
    pthread_mutex_init(&sim->lock, NULL);
    pthread_cond_init(&sim->posted, NULL);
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
    return sim->timers != NULL || sim->closing_head != NULL || sim->held > 0 || jobs_pending(sim);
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
    run_jobs(sim);
    drain_closing(sim);
}

/* With nothing to run and no timer to jump to, only an external source can make progress,
   so wait for it to post, as a real loop would block. */
static void wait_for_external(Sim *sim) {
    pthread_mutex_lock(&sim->lock);
    while (!sim->jobs_head && !sim->timers && !sim->closing_head && sim->held > 0) {
        pthread_cond_wait(&sim->posted, &sim->lock);
    }
    pthread_mutex_unlock(&sim->lock);
}

static void step(Sim *sim) {
    wait_for_external(sim);
    int due = sim->timers && sim->timers->due <= sim->clock;
    if (!due && !sim->closing_head && !jobs_pending(sim) && sim->timers) sim->clock = sim->timers->due;
    round_of_events(sim);
}

void kable_sim_hold(uint8_t *raw) { ((Sim *)raw)->held++; }
void kable_sim_unhold(uint8_t *raw) { ((Sim *)raw)->held--; }

/* A simulated world is idle when no timer is armed and no handle is closing. */
void kable_sim_require_idle(uint8_t *raw) {
    Sim *sim = (Sim *)raw;
    if (sim->timers || sim->closing_head) abort();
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
    timer->due = ms > UINT64_MAX - sim->clock ? UINT64_MAX : sim->clock + ms;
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
static void free_files(Sim *sim);
static void free_endpoints(Sim *sim);

void kable_sim_close(uint8_t *raw) {
    Sim *sim = (Sim *)raw;
    run_jobs(sim);
    drain_closing(sim);
    if (sim->timers) abort();
    free_files(sim);
    free_endpoints(sim);
    pthread_mutex_destroy(&sim->lock);
    pthread_cond_destroy(&sim->posted);
    free(sim);
}

/* ---- simulated sockets ----
   Connections are in-memory byte pipes. Nothing here blocks: an operation that
   can finish posts its completion, and one that cannot waits until a write, a
   close or a connect posts it. Cancelling a read, an accept or a drain retires
   at once; a write is applied when it starts, so it cannot be taken back. */
#include <string.h>

enum { SIM_READ_SIZE = 16384, SIM_DRAIN_LIMIT = 65536 };

typedef struct {
    uint8_t *data;
    size_t len, off, cap;
    int eof;
} Pipe;

typedef struct AcceptRequest AcceptRequest;
typedef struct DrainRequest DrainRequest;

typedef struct Endpoint {
    Sim *sim;
    struct Endpoint *peer;
    Pipe in;               /* bytes the peer wrote to this endpoint */
    int jobs;              /* posted completions that still hold this endpoint */
    int released;
    int scheduled;
    int reading;
    void (*read_ready)(uint8_t *);
    uint8_t *read_context;
    int32_t read_count;
    uint8_t buffer[SIM_READ_SIZE];
    DrainRequest *draining;
    /* listener only */
    int listener;
    uint16_t port;
    struct Endpoint *all_next, *all_prev;
    struct Endpoint *queue_head, *queue_tail, *queue_next;
    AcceptRequest *waiting;
    struct Endpoint *next_listener;
} Endpoint;

struct AcceptRequest {
    Endpoint *listener;
    void (*ready)(uint8_t *);
    uint8_t *context;
    int active;
    Endpoint *result;
};

struct DrainRequest {
    Endpoint *socket;
    void (*ready)(uint8_t *);
    uint8_t *context;
    size_t total;
    int active;
};

typedef struct {
    Endpoint *socket;
    uint8_t *data;
    size_t len;
    void (*ready)(uint8_t *);
    uint8_t *context;
    int32_t status;
} WriteRequest;

static void unlink_endpoint(Endpoint *e) {
    if (e->all_prev) e->all_prev->all_next = e->all_next; else e->sim->endpoints = e->all_next;
    if (e->all_next) e->all_next->all_prev = e->all_prev;
}

static void free_endpoints(Sim *sim) {
    while (sim->endpoints) {
        Endpoint *e = sim->endpoints;
        unlink_endpoint(e);
        free(e->in.data);
        free(e);
    }
}

static void maybe_free(Endpoint *e) {
    if (e->released && e->jobs == 0) {
        unlink_endpoint(e);
        if (e->peer) e->peer->peer = NULL;
        free(e->in.data);
        free(e);
    }
}

static Endpoint *new_endpoint(Sim *sim) {
    Endpoint *e = calloc(1, sizeof *e);
    if (!e) abort();
    e->sim = sim;
    e->all_next = sim->endpoints;
    if (sim->endpoints) sim->endpoints->all_prev = e;
    sim->endpoints = e;
    return e;
}

static void pipe_append(Pipe *pipe, const uint8_t *bytes, size_t len) {
    if (pipe->off == pipe->len) pipe->off = pipe->len = 0;
    if (pipe->len + len > pipe->cap) {
        size_t cap = pipe->cap ? pipe->cap : 256;
        while (cap < pipe->len + len) cap *= 2;
        uint8_t *grown = realloc(pipe->data, cap);
        if (!grown) abort();
        pipe->data = grown;
        pipe->cap = cap;
    }
    memcpy(pipe->data + pipe->len, bytes, len);
    pipe->len += len;
}

static void deliver_event(uint8_t *raw);

/* Something arrived or closed on this endpoint's input: wake whoever waits. */
static void wake(Endpoint *e) {
    if (e->scheduled) return;
    if ((e->reading || e->draining) && (e->in.len > e->in.off || e->in.eof)) {
        e->scheduled = 1;
        e->jobs++;
        post(e->sim, deliver_event, (uint8_t *)e);
    }
}

/* One job serves whichever of a read or a drain waits when it runs, so starting one while the
   other's wakeup is queued cannot lose it. */
static void deliver_event(uint8_t *raw) {
    Endpoint *e = (Endpoint *)raw;
    e->scheduled = 0;
    e->jobs--;
    if (e->reading) {
        size_t available = e->in.len - e->in.off;
        if (available > 0 || e->in.eof) {
            size_t take = available < SIM_READ_SIZE ? available : SIM_READ_SIZE;
            if (take) memcpy(e->buffer, e->in.data + e->in.off, take);
            e->in.off += take;
            e->read_count = (int32_t)take;
            e->reading = 0;
            /* The callback may close the socket, so keep it alive across the call. */
            e->jobs++;
            e->read_ready(e->read_context);
            e->jobs--;
        }
    } else {
        DrainRequest *request = e->draining;
        if (request && request->active) {
            request->total += e->in.len - e->in.off;
            e->in.off = e->in.len;
            if (e->in.eof || request->total >= SIM_DRAIN_LIMIT) {
                request->active = 0;
                e->jobs++;
                request->ready(request->context);
                e->jobs--;
            }
        }
    }
    maybe_free(e);
}

int32_t kable_sim_socket_start_read(uint8_t *raw, uint8_t *native, void (*ready)(uint8_t *), uint8_t *context) {
    (void)native;
    Endpoint *e = (Endpoint *)raw;
    e->reading = 1;
    e->read_ready = ready;
    e->read_context = context;
    wake(e);
    return 0;
}

uint8_t kable_sim_socket_stop_read(uint8_t *raw) {
    ((Endpoint *)raw)->reading = 0;
    return 0;
}

int32_t kable_sim_socket_read_result(uint8_t *raw, uint8_t **bytes) {
    Endpoint *e = (Endpoint *)raw;
    *bytes = e->buffer;
    return e->read_count;
}

static void finish_write(uint8_t *raw) {
    WriteRequest *request = (WriteRequest *)raw;
    Endpoint *e = request->socket;
    request->ready(request->context);
    e->jobs--;
    maybe_free(e);
}

uint8_t *kable_sim_socket_new_write(uint8_t *raw, uint8_t *bytes, size_t len) {
    WriteRequest *request = calloc(1, sizeof *request);
    if (!request) abort();
    request->socket = (Endpoint *)raw;
    request->data = bytes;
    request->len = len;
    return (uint8_t *)request;
}

int32_t kable_sim_socket_start_write(uint8_t *raw, uint8_t *native, void (*ready)(uint8_t *), uint8_t *context) {
    (void)native;
    WriteRequest *request = (WriteRequest *)raw;
    Endpoint *e = request->socket;
    request->ready = ready;
    request->context = context;
    Endpoint *peer = e->peer;
    if (!peer || peer->in.eof) {
        request->status = -32; /* EPIPE */
    } else if (request->len) {
        pipe_append(&peer->in, request->data, request->len);
        wake(peer);
    }
    e->jobs++;
    post(e->sim, finish_write, (uint8_t *)request);
    return 0;
}

uint8_t kable_sim_socket_stop_write(uint8_t *raw) {
    WriteRequest *request = (WriteRequest *)raw;
    /* A write cannot be taken back: cancelling it ends this side's output.
       The completion still arrives. */
    Endpoint *peer = request->socket->peer;
    if (peer) { peer->in.eof = 1; wake(peer); }
    return 1;
}

int32_t kable_sim_socket_collect_write(uint8_t *raw) {
    WriteRequest *request = (WriteRequest *)raw;
    int32_t status = request->status;
    free(request);
    return status;
}

uint8_t *kable_sim_socket_new_drain(uint8_t *raw) {
    DrainRequest *request = calloc(1, sizeof *request);
    if (!request) abort();
    request->socket = (Endpoint *)raw;
    return (uint8_t *)request;
}

int32_t kable_sim_socket_start_drain(uint8_t *raw, uint8_t *native, void (*ready)(uint8_t *), uint8_t *context) {
    (void)native;
    DrainRequest *request = (DrainRequest *)raw;
    Endpoint *e = request->socket;
    request->ready = ready;
    request->context = context;
    request->active = 1;
    e->draining = request;
    /* End this side's output, then discard what the peer still sends. */
    if (e->peer) { e->peer->in.eof = 1; wake(e->peer); }
    wake(e);
    return 0;
}

uint8_t kable_sim_socket_stop_drain(uint8_t *raw) {
    DrainRequest *request = (DrainRequest *)raw;
    request->active = 0;
    return 0;
}

void kable_sim_socket_collect_drain(uint8_t *raw) {
    DrainRequest *request = (DrainRequest *)raw;
    if (request->socket->draining == request) request->socket->draining = NULL;
    free(request);
}

/* Releases a socket: the peer sees the end of the stream. */
void kable_sim_socket_close(uint8_t *raw) {
    Endpoint *e = (Endpoint *)raw;
    if (e->peer) { e->peer->in.eof = 1; wake(e->peer); }
    e->reading = 0;
    e->released = 1;
    maybe_free(e);
}

/* ---- listeners ---- */

uint8_t *kable_sim_listener_open(uint8_t *raw_sim, uint16_t port, int32_t *error) {
    Sim *sim = (Sim *)raw_sim;
    if (port == 0) {
        /* The first free port from the counter, wrapping inside 40000..65535. */
        for (int tries = 0; tries < 25536 && port == 0; tries++) {
            uint16_t candidate = 40000 + (sim->next_port++ % 25536);
            int taken = 0;
            for (Endpoint *l = sim->listeners; l; l = l->next_listener) if (l->port == candidate) taken = 1;
            if (!taken) port = candidate;
        }
        if (port == 0) { *error = -98; return NULL; }
    }
    for (Endpoint *l = sim->listeners; l; l = l->next_listener) {
        if (l->port == port) { *error = -98; return NULL; } /* EADDRINUSE */
    }
    Endpoint *listener = new_endpoint(sim);
    listener->listener = 1;
    listener->port = port;
    listener->next_listener = sim->listeners;
    sim->listeners = listener;
    *error = 0;
    return (uint8_t *)listener;
}

uint16_t kable_sim_listener_port(uint8_t *raw) { return ((Endpoint *)raw)->port; }

uint8_t *kable_sim_accept_new(uint8_t *raw) {
    AcceptRequest *request = calloc(1, sizeof *request);
    if (!request) abort();
    request->listener = (Endpoint *)raw;
    return (uint8_t *)request;
}

static void deliver_accept(uint8_t *raw) {
    Endpoint *listener = (Endpoint *)raw;
    listener->jobs--;
    AcceptRequest *request = listener->waiting;
    if (request && request->active && listener->queue_head) {
        Endpoint *socket = listener->queue_head;
        listener->queue_head = socket->queue_next;
        if (!listener->queue_head) listener->queue_tail = NULL;
        socket->queue_next = NULL;
        request->result = socket;
        request->active = 0;
        listener->waiting = NULL;
        listener->jobs++;
        request->ready(request->context);
        listener->jobs--;
    }
    maybe_free(listener);
}

static void schedule_accept(Endpoint *listener) {
    if (listener->waiting && listener->waiting->active && listener->queue_head) {
        listener->jobs++;
        post(listener->sim, deliver_accept, (uint8_t *)listener);
    }
}

int32_t kable_sim_accept_start(uint8_t *raw, uint8_t *native, void (*ready)(uint8_t *), uint8_t *context) {
    (void)native;
    AcceptRequest *request = (AcceptRequest *)raw;
    request->ready = ready;
    request->context = context;
    request->active = 1;
    request->listener->waiting = request;
    schedule_accept(request->listener);
    return 0;
}

uint8_t kable_sim_accept_stop(uint8_t *raw) {
    AcceptRequest *request = (AcceptRequest *)raw;
    request->active = 0;
    if (request->listener->waiting == request) request->listener->waiting = NULL;
    return 0;
}

int32_t kable_sim_accept_collect(uint8_t *raw, uint8_t **socket) {
    AcceptRequest *request = (AcceptRequest *)raw;
    *socket = (uint8_t *)request->result;
    int32_t status = request->result ? 0 : -1;
    free(request);
    return status;
}

/* Opens a connection to a listening port. Returns the client end, or NULL if
   nothing listens there. The server end waits in the listener's queue. */
uint8_t *kable_sim_connect(uint8_t *raw_sim, uint16_t port) {
    Sim *sim = (Sim *)raw_sim;
    Endpoint *listener = NULL;
    for (Endpoint *l = sim->listeners; l; l = l->next_listener) if (l->port == port) listener = l;
    if (!listener) return NULL;
    Endpoint *client = new_endpoint(sim);
    Endpoint *server = new_endpoint(sim);
    client->peer = server;
    server->peer = client;
    if (listener->queue_tail) listener->queue_tail->queue_next = server; else listener->queue_head = server;
    listener->queue_tail = server;
    schedule_accept(listener);
    return (uint8_t *)client;
}

void kable_sim_listener_close(uint8_t *raw) {
    Endpoint *listener = (Endpoint *)raw;
    Sim *sim = listener->sim;
    for (Endpoint **at = &sim->listeners; *at; at = &(*at)->next_listener) {
        if (*at == listener) { *at = listener->next_listener; break; }
    }
    while (listener->queue_head) {
        Endpoint *socket = listener->queue_head;
        listener->queue_head = socket->queue_next;
        kable_sim_socket_close((uint8_t *)socket);
    }
    listener->released = 1;
    maybe_free(listener);
}


/* ---- termination ----
   The simulated world never gets a signal by itself. A test raises one with
   kable_sim_terminate, which ends every wait for it, now and later. */

typedef struct SignalWait {
    Sim *sim;
    void (*ready)(uint8_t *);
    uint8_t *context;
    int active;
    int posted;
    int orphaned; /* freed while its delivery was queued: the job frees it */
    struct SignalWait *next;
} SignalWait;

uint8_t *kable_sim_signal_new(void) {
    SignalWait *wait = calloc(1, sizeof *wait);
    if (!wait) abort();
    return (uint8_t *)wait;
}

static void deliver_signal(uint8_t *raw) {
    SignalWait *wait = (SignalWait *)raw;
    wait->posted = 0;
    if (wait->orphaned) { free(wait); return; }
    if (wait->active) {
        wait->active = 0;
        wait->ready(wait->context);
    }
}

static void post_signal(SignalWait *wait) {
    if (wait->posted) return;
    wait->posted = 1;
    post(wait->sim, deliver_signal, (uint8_t *)wait);
}

int32_t kable_sim_signal_start(uint8_t *raw, uint8_t *native, void (*ready)(uint8_t *), uint8_t *context) {
    SignalWait *wait = (SignalWait *)raw;
    Sim *sim = (Sim *)native;
    wait->sim = sim;
    wait->ready = ready;
    wait->context = context;
    wait->active = 1;
    wait->next = sim->signals;
    sim->signals = wait;
    if (sim->terminated) post_signal(wait);
    return 0;
}

uint8_t kable_sim_signal_stop(uint8_t *raw) {
    SignalWait *wait = (SignalWait *)raw;
    wait->active = 0;
    return 0;
}

void kable_sim_signal_free(uint8_t *raw) {
    SignalWait *wait = (SignalWait *)raw;
    Sim *sim = wait->sim;
    if (sim) {
        for (SignalWait **at = &sim->signals; *at; at = &(*at)->next) {
            if (*at == wait) { *at = wait->next; break; }
        }
    }
    if (wait->posted) { wait->orphaned = 1; wait->active = 0; return; }
    free(wait);
}

void kable_sim_terminate(uint8_t *raw_sim) {
    Sim *sim = (Sim *)raw_sim;
    sim->terminated = 1;
    for (SignalWait *wait = sim->signals; wait; wait = wait->next) if (wait->active) post_signal(wait);
}

/* Posted work runs on the next turn, like a completion. The simulator is
   single-threaded, so only the thread that turns it may post. */
void kable_sim_post(uint8_t *raw, void (*run)(uint8_t *), uint8_t *arg) { post((Sim *)raw, run, arg); }

/* Moves virtual time forward without waiting for a timer, as a host's own clock does,
   firing whatever comes due. Returns the new time. */
uint64_t kable_sim_advance(uint8_t *raw, uint64_t ms) {
    Sim *sim = (Sim *)raw;
    uint64_t target = ms > UINT64_MAX - sim->clock ? UINT64_MAX : sim->clock + ms;
    while (sim->timers && sim->timers->due <= target) {
        if (sim->timers->due > sim->clock) sim->clock = sim->timers->due;
        round_of_events(sim);
    }
    sim->clock = target;
    round_of_events(sim);
    return sim->clock;
}

/* ---- simulated files ----
   Files are byte strings registered by name; the newest registration of a name
   wins and older ones stay readable by handles already open. Opening and
   reading post their completion, and cancelling one lets it arrive. */
typedef struct SimFile {
    char *path;
    size_t path_len;
    uint8_t *data;
    size_t len;
    struct SimFile *next;
} SimFile;

static void free_files(Sim *sim) {
    while (sim->files) {
        SimFile *file = sim->files;
        sim->files = file->next;
        free(file->path);
        free(file->data);
        free(file);
    }
}

void kable_sim_file_put(uint8_t *raw, const uint8_t *path, size_t path_len, const uint8_t *data, size_t len) {
    Sim *sim = (Sim *)raw;
    SimFile *file = calloc(1, sizeof *file);
    if (!file) abort();
    file->path = malloc(path_len ? path_len : 1);
    file->data = malloc(len ? len : 1);
    if (!file->path || !file->data) abort();
    memcpy(file->path, path, path_len);
    memcpy(file->data, data, len);
    file->path_len = path_len;
    file->len = len;
    file->next = sim->files;
    sim->files = file;
}

typedef struct {
    int reading;
    int kind; /* 0 open, 1 read, 2 create, 3 write */
    const uint8_t *bytes;
    char *path;
    size_t path_len;
    SimFile *file;
    uint64_t offset;
    size_t limit;
    int32_t status;
    size_t count;
    void (*ready)(uint8_t *);
    uint8_t *context;
} FileRequest;

uint8_t *kable_sim_file_open_new(const uint8_t *path, size_t path_len) {
    FileRequest *request = calloc(1, sizeof *request);
    if (!request) abort();
    request->path = malloc(path_len ? path_len : 1);
    if (!request->path) abort();
    memcpy(request->path, path, path_len);
    request->path_len = path_len;
    return (uint8_t *)request;
}

uint8_t *kable_sim_file_read_new(uint8_t *file, uint64_t offset, size_t limit) {
    FileRequest *request = calloc(1, sizeof *request);
    if (!request) abort();
    request->reading = 1;
    request->kind = 1;
    request->file = (SimFile *)file;
    request->offset = offset;
    request->limit = limit;
    return (uint8_t *)request;
}

static void finish_file(uint8_t *raw) {
    FileRequest *request = (FileRequest *)raw;
    request->ready(request->context);
}

int32_t kable_sim_file_start(uint8_t *raw, uint8_t *native, void (*ready)(uint8_t *), uint8_t *context) {
    FileRequest *request = (FileRequest *)raw;
    Sim *sim = (Sim *)native;
    request->ready = ready;
    request->context = context;
    if (request->kind == 3) {
        SimFile *file = request->file;
        size_t end = (size_t)request->offset + request->limit;
        if (request->limit > 0 && end > file->len) {
            uint8_t *grown = realloc(file->data, end ? end : 1);
            if (!grown) abort();
            memset(grown + file->len, 0, end - file->len);
            file->data = grown;
            file->len = end;
        }
        if (request->limit > 0) memcpy(file->data + request->offset, request->bytes, request->limit);
        request->count = request->limit;
    } else if (request->kind == 1) {
        SimFile *file = request->file;
        if (request->offset < file->len) {
            size_t remaining = file->len - (size_t)request->offset;
            request->count = remaining < request->limit ? remaining : request->limit;
        }
    } else {
        SimFile *found = NULL;
        for (SimFile *file = sim->files; file; file = file->next) {
            if (file->path_len == request->path_len && !memcmp(file->path, request->path, file->path_len)) {
                found = file;
                break;
            }
        }
        if (request->kind == 2) {
            if (found) {
                request->status = -17; /* EEXIST */
            } else {
                kable_sim_file_put(native, (const uint8_t *)request->path, request->path_len, (const uint8_t *)"", 0);
                request->file = sim->files;
            }
        } else if (found) {
            request->file = found;
        } else {
            request->status = -2; /* ENOENT */
        }
    }
    post(sim, finish_file, raw);
    return 0;
}

uint8_t kable_sim_file_stop(uint8_t *raw) { (void)raw; return 1; }

/* Returns 0 and the file with its length, or a negative error. Frees the request. */
int32_t kable_sim_file_open_collect(uint8_t *raw, uint8_t **file, uint64_t *len) {
    FileRequest *request = (FileRequest *)raw;
    int32_t status = request->status;
    if (status == 0) { *file = (uint8_t *)request->file; *len = request->file->len; }
    free(request->path);
    free(request);
    return status;
}

/* Returns the bytes read, at the pointer, valid until the request is freed. */
size_t kable_sim_file_read_count(uint8_t *raw, uint8_t **bytes) {
    FileRequest *request = (FileRequest *)raw;
    *bytes = request->count ? request->file->data + request->offset : NULL;
    return request->count;
}

void kable_sim_file_free(uint8_t *raw) { free(raw); }

uint64_t kable_sim_file_length(uint8_t *file) { return ((SimFile *)file)->len; }

/* ---- outbound connections ---- */
typedef struct {
    uint16_t port;
    Sim *sim;
    int cancelled;
    Endpoint *client;
    void (*ready)(uint8_t *);
    uint8_t *context;
} ConnectRequest;

uint8_t *kable_sim_connect_new(uint16_t port) {
    ConnectRequest *request = calloc(1, sizeof *request);
    if (!request) abort();
    request->port = port;
    return (uint8_t *)request;
}

/* The connection is made when the job runs, so cancelling before then leaves nothing queued
   on the listener. */
static void finish_connect(uint8_t *raw) {
    ConnectRequest *request = (ConnectRequest *)raw;
    if (!request->cancelled) request->client = (Endpoint *)kable_sim_connect((uint8_t *)request->sim, request->port);
    request->ready(request->context);
}

int32_t kable_sim_connect_start(uint8_t *raw, uint8_t *native, void (*ready)(uint8_t *), uint8_t *context) {
    ConnectRequest *request = (ConnectRequest *)raw;
    request->ready = ready;
    request->context = context;
    request->sim = (Sim *)native;
    post((Sim *)native, finish_connect, raw);
    return 0;
}

uint8_t kable_sim_connect_stop(uint8_t *raw) { ((ConnectRequest *)raw)->cancelled = 1; return 1; }

/* Returns the client end, or a negative error (ECONNREFUSED); frees the request. */
int32_t kable_sim_connect_collect(uint8_t *raw, uint8_t **socket) {
    ConnectRequest *request = (ConnectRequest *)raw;
    *socket = (uint8_t *)request->client;
    int32_t status = request->client ? 0 : -111;
    free(request);
    return status;
}

uint8_t *kable_sim_file_create_new(const uint8_t *path, size_t path_len) {
    FileRequest *request = (FileRequest *)kable_sim_file_open_new(path, path_len);
    request->kind = 2;
    return (uint8_t *)request;
}

/* The bytes must stay valid until the request is collected. */
uint8_t *kable_sim_file_write_new(uint8_t *file, uint64_t offset, const uint8_t *bytes, size_t len) {
    FileRequest *request = calloc(1, sizeof *request);
    if (!request) abort();
    request->kind = 3;
    request->file = (SimFile *)file;
    request->offset = offset;
    request->bytes = bytes;
    request->limit = len;
    return (uint8_t *)request;
}

size_t kable_sim_file_write_count(uint8_t *raw) { return ((FileRequest *)raw)->count; }
