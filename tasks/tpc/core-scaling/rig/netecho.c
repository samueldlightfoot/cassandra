// Open-loop request/response load with no application work: what the hosts and network alone add to a round trip.
//   server: netecho s <port> <threads> <req bytes> <resp bytes>
//   client: netecho c <host> <port> <conns> <threads> <rate> <warm s> <meas s> <req bytes> <resp bytes>  -> JSON
// Each request carries its intended send time; the server answers each one with a response that echoes it, in
// order, so latency is coordinated-omission corrected and needs no request ids.
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

#define STAMP 16
#define HBUCKETS 200000            /* 1 us buckets to 200 ms */

static int REQ, RESP;

static int64_t now_ns(void) { struct timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return t.tv_sec * 1000000000LL + t.tv_nsec; }
static void die(const char *m) { perror(m); exit(1); }

typedef struct { char *b; size_t n, cap, off; } buf_t;
static void put(buf_t *o, const void *p, size_t n) {
    if (o->n + n > o->cap) { o->cap = (o->n + n) * 2; o->b = realloc(o->b, o->cap); }
    memcpy(o->b + o->n, p, n); o->n += n;
}
// Write what the socket takes; the rest stays queued. Returns -1 when the peer is gone.
static int drain(int fd, buf_t *o) {
    while (o->off < o->n) {
        ssize_t w = write(fd, o->b + o->off, o->n - o->off);
        if (w < 0) return errno == EAGAIN ? 0 : -1;
        o->off += w;
    }
    o->n = o->off = 0; return 0;
}

typedef struct { int fd; size_t have; char stamp[STAMP]; buf_t out; int64_t sent_at_window; } conn_t;

static void nodelay(int fd) { int one = 1; setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one); }

/* ---------------- server ---------------- */
static int PORT;
static void *serve(void *arg) {
    (void)arg;
    int ls = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0), one = 1;
    setsockopt(ls, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    setsockopt(ls, SOL_SOCKET, SO_REUSEPORT, &one, sizeof one);   // one listener per thread: kernel spreads conns
    struct sockaddr_in a = { .sin_family = AF_INET, .sin_port = htons(PORT), .sin_addr.s_addr = INADDR_ANY };
    if (bind(ls, (void *)&a, sizeof a) || listen(ls, 4096)) die("listen");
    int ep = epoll_create1(0);
    struct epoll_event ev = { .events = EPOLLIN, .data.ptr = NULL };
    epoll_ctl(ep, EPOLL_CTL_ADD, ls, &ev);
    char *rb = malloc(1 << 16), *resp = calloc(1, RESP);
    struct epoll_event evs[256];
    for (;;) {
        int n = epoll_wait(ep, evs, 256, -1);
        for (int i = 0; i < n; i++) {
            conn_t *c = evs[i].data.ptr;
            if (!c) {
                int fd;
                while ((fd = accept4(ls, NULL, NULL, SOCK_NONBLOCK)) >= 0) {
                    nodelay(fd); c = calloc(1, sizeof *c); c->fd = fd;
                    struct epoll_event e = { .events = EPOLLIN, .data.ptr = c };
                    epoll_ctl(ep, EPOLL_CTL_ADD, fd, &e);
                }
                continue;
            }
            int dead = 0;
            if (evs[i].events & EPOLLIN) for (;;) {
                ssize_t r = read(c->fd, rb, 1 << 16);
                if (r == 0 || (r < 0 && errno != EAGAIN)) { dead = 1; break; }
                if (r < 0) break;
                for (ssize_t p = 0; p < r;) {           // byte stream -> whole requests -> one response each
                    size_t take = REQ - c->have; if (take > (size_t)(r - p)) take = r - p;
                    if (c->have < STAMP) { size_t s = STAMP - c->have; if (s > take) s = take; memcpy(c->stamp + c->have, rb + p, s); }
                    c->have += take; p += take;
                    if (c->have == (size_t)REQ) { memcpy(resp, c->stamp, STAMP); put(&c->out, resp, RESP); c->have = 0; }
                }
            }
            // One write per readable batch, as a server flushes after a read loop.
            if (!dead && drain(c->fd, &c->out) < 0) dead = 1;
            if (dead) { close(c->fd); free(c->out.b); free(c); continue; }
            struct epoll_event e = { .events = EPOLLIN | (c->out.n ? EPOLLOUT : 0), .data.ptr = c };
            epoll_ctl(ep, EPOLL_CTL_MOD, c->fd, &e);
        }
    }
    return NULL;
}

/* ---------------- client ---------------- */
typedef struct {
    int id, nconn; conn_t *c; double rate; int64_t t0, w0, w1, end;
    int64_t *hist, sent, recv, late, maxlag; double cpu_s;
} worker_t;
static const char *HOST;

static void *load(void *arg) {
    worker_t *w = arg;
    int ep = epoll_create1(0);
    for (int i = 0; i < w->nconn; i++) {
        int fd = socket(AF_INET, SOCK_STREAM, 0);
        struct sockaddr_in a = { .sin_family = AF_INET, .sin_port = htons(PORT) };
        inet_pton(AF_INET, HOST, &a.sin_addr);
        if (connect(fd, (void *)&a, sizeof a)) die("connect");
        nodelay(fd);
        if (fcntl(fd, F_SETFL, O_NONBLOCK) < 0) die("fcntl");
        w->c[i].fd = fd;
        struct epoll_event e = { .events = EPOLLIN, .data.ptr = &w->c[i] };
        epoll_ctl(ep, EPOLL_CTL_ADD, fd, &e);
    }
    char *req = calloc(1, REQ), *rb = malloc(1 << 16);
    int64_t iv = (int64_t)(1e9 / w->rate), next = w->t0 + (int64_t)(iv * (double)w->id / 64), rr = 0;
    struct epoll_event evs[256];
    for (;;) {
        int64_t now = now_ns();
        if (now >= w->end) break;
        while (next <= now && next < w->w1 + 1000000000LL) {   // stop sending 1 s before the end: let replies drain
            conn_t *c = &w->c[rr++ % w->nconn];
            memcpy(req, &next, 8);
            if (now - next > w->maxlag && next >= w->w0 && next < w->w1) w->maxlag = now - next;
            if (now - next > 1000000 && next >= w->w0 && next < w->w1) w->late++;
            if (c->out.n) put(&c->out, req, REQ);
            else { ssize_t x = write(c->fd, req, REQ);
                   if (x < 0) { if (errno != EAGAIN) die("write"); x = 0; }
                   if (x < REQ) { put(&c->out, req + x, REQ - x);
                       struct epoll_event e = { .events = EPOLLIN | EPOLLOUT, .data.ptr = c };
                       epoll_ctl(ep, EPOLL_CTL_MOD, c->fd, &e); } }
            if (next >= w->w0 && next < w->w1) w->sent++;
            next += iv;
        }
        int64_t wait = next - now_ns(); if (wait < 0) wait = 0; if (wait > 10000000) wait = 10000000;
        struct timespec to = { wait / 1000000000LL, wait % 1000000000LL };
        static int pwait2 = 1;                      // epoll_pwait2 (Linux 5.11+) waits to the ns; epoll_wait to the ms
        int n = pwait2 ? syscall(SYS_epoll_pwait2, ep, evs, 256, &to, NULL, 0) : -1;
        if (n < 0 && pwait2 && errno == ENOSYS) pwait2 = 0;
        if (!pwait2) n = epoll_wait(ep, evs, 256, (int)(wait / 1000000));
        if (n < 0 && errno != EINTR) die("epoll");
        for (int i = 0; i < n; i++) {
            conn_t *c = evs[i].data.ptr;
            if (evs[i].events & EPOLLOUT) {
                if (drain(c->fd, &c->out) < 0) die("drain");
                if (!c->out.n) { struct epoll_event e = { .events = EPOLLIN, .data.ptr = c }; epoll_ctl(ep, EPOLL_CTL_MOD, c->fd, &e); }
            }
            if (!(evs[i].events & EPOLLIN)) continue;
            for (;;) {
                ssize_t r = read(c->fd, rb, 1 << 16);
                if (r == 0) { fprintf(stderr, "server closed\n"); exit(1); }
                if (r < 0) { if (errno == EAGAIN) break; die("read"); }
                int64_t t = now_ns();
                for (ssize_t p = 0; p < r;) {
                    size_t take = RESP - c->have; if (take > (size_t)(r - p)) take = r - p;
                    if (c->have < 8) { size_t s = 8 - c->have; if (s > take) s = take; memcpy(c->stamp + c->have, rb + p, s); }
                    c->have += take; p += take;
                    if (c->have == (size_t)RESP) {
                        int64_t s; memcpy(&s, c->stamp, 8); c->have = 0;
                        if (s >= w->w0 && s < w->w1) {
                            int64_t us = (t - s) / 1000; if (us >= HBUCKETS) us = HBUCKETS - 1;
                            w->hist[us]++; w->recv++;
                        }
                    }
                }
            }
        }
    }
    struct rusage ru; getrusage(RUSAGE_THREAD, &ru);
    w->cpu_s = ru.ru_utime.tv_sec + ru.ru_stime.tv_sec + (ru.ru_utime.tv_usec + ru.ru_stime.tv_usec) / 1e6;
    return NULL;
}

static double q(const int64_t *h, int64_t n, double f) {
    int64_t want = (int64_t)(f * n), acc = 0;
    for (int i = 0; i < HBUCKETS; i++) if ((acc += h[i]) > want) return (i + 0.5) / 1000.0;
    return HBUCKETS / 1000.0;
}

int main(int argc, char **argv) {
    if (argc == 6 && argv[1][0] == 's') {
        PORT = atoi(argv[2]); int th = atoi(argv[3]); REQ = atoi(argv[4]); RESP = atoi(argv[5]);
        pthread_t t; for (int i = 0; i < th; i++) pthread_create(&t, NULL, serve, NULL);
        pause(); return 0;
    }
    if (argc != 11 || argv[1][0] != 'c') { fprintf(stderr, "usage: see source header\n"); return 2; }
    HOST = argv[2]; PORT = atoi(argv[3]);
    int conns = atoi(argv[4]), th = atoi(argv[5]); double rate = atof(argv[6]);
    int warm = atoi(argv[7]), meas = atoi(argv[8]); REQ = atoi(argv[9]); RESP = atoi(argv[10]);
    if (REQ < STAMP || RESP < STAMP || conns % th) { fprintf(stderr, "sizes >= %d, conns divisible by threads\n", STAMP); return 2; }
    worker_t *w = calloc(th, sizeof *w);
    int64_t t0 = now_ns() + 2000000000LL;              // connect everything first, then start together
    for (int i = 0; i < th; i++) {
        w[i] = (worker_t){ .id = i, .nconn = conns / th, .c = calloc(conns / th, sizeof(conn_t)), .rate = rate / th,
                           .t0 = t0, .w0 = t0 + warm * 1000000000LL, .w1 = t0 + (warm + meas) * 1000000000LL,
                           .hist = calloc(HBUCKETS, sizeof(int64_t)) };
        w[i].end = w[i].w1 + 2000000000LL;
    }
    pthread_t *ts = calloc(th, sizeof *ts);
    for (int i = 0; i < th; i++) pthread_create(&ts[i], NULL, load, &w[i]);
    int64_t *h = calloc(HBUCKETS, sizeof(int64_t)), sent = 0, recv = 0, late = 0, maxlag = 0; double cpu = 0, cpumax = 0;
    for (int i = 0; i < th; i++) {
        pthread_join(ts[i], NULL);
        for (int b = 0; b < HBUCKETS; b++) h[b] += w[i].hist[b];
        sent += w[i].sent; recv += w[i].recv; late += w[i].late; if (w[i].maxlag > maxlag) maxlag = w[i].maxlag;
        cpu += w[i].cpu_s; if (w[i].cpu_s > cpumax) cpumax = w[i].cpu_s;
    }
    printf("{\"conns\": %d, \"threads\": %d, \"offered\": %.0f, \"sent\": %lld, \"received\": %lld, \"rate\": %.1f, "
           "\"p50_ms\": %.4f, \"p90_ms\": %.4f, \"p99_ms\": %.4f, \"p999_ms\": %.4f, \"max_ms\": %.4f, "
           "\"late_sends\": %lld, \"max_send_lag_ms\": %.3f, \"thread_cpu_max_pct\": %.1f}\n",
           conns, th, rate, (long long)sent, (long long)recv, (double)recv / meas,
           q(h, recv, .5), q(h, recv, .9), q(h, recv, .99), q(h, recv, .999), q(h, recv, 1.0 - 1e-12),
           (long long)late, maxlag / 1e6, 100.0 * cpumax / (warm + meas + 3));
    return recv == sent ? 0 : 3;
}
