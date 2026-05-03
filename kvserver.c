/*
 * kvserver.c -- Mini-KV server entry point
 *
 * Project 2, CprE 3080, Spring 2026
 *
 * Starter scaffolding: this file gives you a working TCP listener and an
 * argument parser. Everything else -- accept loop, protocol, hash table,
 * thread pool, RW locking, TTL sweeper -- is yours to write.
 *
 * Build: run `make` in this directory. See the provided Makefile.
 */

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>
#include <pthread.h>

#include "kv.h"

/* -------- Globals ------------------------------------------------------- */

static volatile sig_atomic_t g_shutdown = 0;

static void sigint_handler(int sig) {
    (void)sig;
    g_shutdown = 1;
}

/* -------- Socket helpers ------------------------------------------------ */

/* Create a listening TCP socket bound to the given port. Returns fd or -1. */
static int make_listen_socket(int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        perror("socket");
        return -1;
    }
    int opt = 1;
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        perror("setsockopt");
        close(fd);
        return -1;
    }
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family      = AF_INET;
    addr.sin_port        = htons((uint16_t)port);
    addr.sin_addr.s_addr = htonl(INADDR_ANY);

    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("bind");
        close(fd);
        return -1;
    }
    if (listen(fd, 64) < 0) {
        perror("listen");
        close(fd);
        return -1;
    }
    return fd;
}

/* -------- Worker thread ------------------------------------------------- */

/* Each worker pulls connection fds off the shared queue and serves them to
 * completion. Returns when the queue is shut down and drained. */
static void *worker_main(void *arg) {
    kv_queue_t *q = (kv_queue_t *)arg;
    for (;;) {
        int fd = kv_queue_pop(q);
        if (fd < 0) break;
        handle_client(fd);
        close(fd);
    }
    return NULL;
}

/* -------- Entry point --------------------------------------------------- */

static void usage(const char *prog) {
    fprintf(stderr,
        "usage: %s <port> <num_workers> <num_buckets> [sweeper_interval_ms]\n"
        "   port                TCP port to listen on (1-65535)\n"
        "   num_workers         number of worker threads (>=1)\n"
        "   num_buckets         hash-table bucket count (>=1)\n"
        "   sweeper_interval_ms default 500\n",
        prog);
}

int main(int argc, char **argv) {
    if (argc < 4 || argc > 5) {
        usage(argv[0]);
        return 1;
    }
    int port         = atoi(argv[1]);
    int num_workers  = atoi(argv[2]);
    int num_buckets  = atoi(argv[3]);
    int sweeper_ms   = (argc == 5) ? atoi(argv[4]) : 500;

    if (port <= 0 || port > 65535 || num_workers < 1 ||
        num_buckets < 1 || sweeper_ms <= 0) {
        usage(argv[0]);
        return 1;
    }

    /* Install Ctrl-C handler for clean shutdown. */
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = sigint_handler;
    sigaction(SIGINT,  &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    /* Ignore SIGPIPE: writes to closed sockets should fail with EPIPE, not
     * kill the server. */
    signal(SIGPIPE, SIG_IGN);

    int listen_fd = make_listen_socket(port);
    if (listen_fd < 0) return 1;

    fprintf(stderr,
        "kvserver: listening on port %d "
        "(workers=%d, buckets=%d, sweeper=%dms)\n",
        port, num_workers, num_buckets, sweeper_ms);

    /* ================================================================
     * TODO (Stage 1): Sequential accept loop.
     *   while (!g_shutdown) {
     *       int conn = accept(listen_fd, NULL, NULL);
     *       if (conn < 0) { ...handle EINTR on signal, else perror... }
     *       handle_client(conn);
     *       close(conn);
     *   }
     *
     * TODO (Stage 2): Initialize work queue + spawn worker threads.
     *                 The accept loop now enqueues conn fds instead of
     *                 calling handle_client directly.
     *
     * TODO (Stage 3): Initialize the hash table's rwlock before the accept
     *                 loop starts.
     *
     * TODO (Stage 4): Spawn the sweeper thread; join it on shutdown.
     *
     * TODO (shutdown): drain queue, join all threads, free everything.
     * ================================================================ */


     kv_table_init(num_buckets);

    /* Bonus stage: replay the WAL into the table before anyone else can
     * touch it. Nothing else is alive yet so we do not need any locking. */
    if (wal_init("kvstore.wal") != 0) {
        fprintf(stderr, "wal: init failed, exiting\n");
        return 1;
    }

    /* Bounded queue sized at 2x worker count, per the spec recommendation. */
    kv_queue_t queue;
    kv_queue_init(&queue, num_workers * 2);

    /* Stage 4: spawn the background TTL sweeper. */
    typedef struct { int interval_ms; } sweeper_arg_t;
    static sweeper_arg_t sweeper_cfg;
    sweeper_cfg.interval_ms = sweeper_ms;
    pthread_t sweeper_tid;
    if (pthread_create(&sweeper_tid, NULL, sweeper_main, &sweeper_cfg) != 0) {
        perror("pthread_create sweeper");
        return 1;
    }

    /* Spawn the worker pool. */
    pthread_t *workers = malloc(sizeof(pthread_t) * (size_t)num_workers);
    if (workers == NULL) {
        perror("malloc");
        return 1;
    }
    for (int i = 0; i < num_workers; i++) {
        if (pthread_create(&workers[i], NULL, worker_main, &queue) != 0) {
            perror("pthread_create");
            return 1;
        }
    }

    /* Stage 2: main thread is the producer. Accept connections and push
     * their fds onto the shared queue. Workers consume and serve. */
    while (!g_shutdown) {
        int conn = accept(listen_fd, NULL, NULL);
        if (conn < 0) {
            if (errno == EINTR) continue;
            if (g_shutdown) break;
            perror("accept");
            continue;
        }
        if (kv_queue_push(&queue, conn) < 0) {
            close(conn);    /* shutdown raced with accept */
            break;
        }
    }

    /* Clean shutdown: stop accepting, signal the queue, let workers drain
     * any in-flight fds, join everyone, free everything. */
    kv_queue_shutdown(&queue);
    for (int i = 0; i < num_workers; i++) {
        pthread_join(workers[i], NULL);
    }

    /* Stage 4: stop the sweeper and wait for it to finish its current pass. */
    g_sweeper_stop = 1;
    pthread_join(sweeper_tid, NULL);

    free(workers);
    kv_queue_destroy(&queue);

    /* Bonus stage: flush and close the WAL before tearing down the table. */
    wal_close();

    kv_table_destroy();

    close(listen_fd);
    return 0;
}
