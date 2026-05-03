/*
 * bench_client.c -- Mini-KV concurrent benchmark client
 *
 * Usage:
 *   ./bench_client <host> <port> <num_clients> <ops_per_client> <read_pct>
 *
 * Spawns num_clients threads. Each opens its own TCP connection, runs
 * ops_per_client operations drawn from a 1000-key pool, and reads the
 * server's reply line for every command before issuing the next one.
 * After all threads finish, we print total wall-clock time and the
 * overall throughput in operations per second.
 */

#include <arpa/inet.h>
#include <errno.h>
#include <netdb.h>
#include <netinet/in.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

#define KEY_POOL_SIZE 1000

/* Per-thread argument passed via pthread_create. */
typedef struct {
    const char *host;
    int         port;
    int         ops;
    int         read_pct;
    unsigned    seed;
} client_arg_t;

/* Open a TCP connection to host:port. Returns fd or -1. */
static int connect_to(const char *host, int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port   = htons((uint16_t)port);

    /* Resolve numeric IP first; fall back to gethostbyname for hostnames. */
    if (inet_pton(AF_INET, host, &addr.sin_addr) != 1) {
        struct hostent *he = gethostbyname(host);
        if (he == NULL) { close(fd); return -1; }
        memcpy(&addr.sin_addr, he->h_addr_list[0], (size_t)he->h_length);
    }
    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        close(fd);
        return -1;
    }
    return fd;
}

/* Send a complete buffer, retrying on partial writes. */
static int write_all(int fd, const char *buf, size_t len) {
    while (len > 0) {
        ssize_t n = write(fd, buf, len);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        buf += n;
        len -= (size_t)n;
    }
    return 0;
}

/* Read one '\n' terminated line from fd into buf. Returns length on success
 * or -1 on disconnect. */
static int read_line(int fd, char *buf, size_t cap) {
    size_t pos = 0;
    while (pos < cap - 1) {
        char c;
        ssize_t n = read(fd, &c, 1);
        if (n <= 0) {
            if (n < 0 && errno == EINTR) continue;
            return -1;
        }
        if (c == '\n') break;
        buf[pos++] = c;
    }
    buf[pos] = '\0';
    return (int)pos;
}

static void *client_main(void *arg) {
    client_arg_t *cfg = (client_arg_t *)arg;
    unsigned seed = cfg->seed;

    int fd = connect_to(cfg->host, cfg->port);
    if (fd < 0) {
        fprintf(stderr, "client: connect failed\n");
        return NULL;
    }

    char cmd[512];
    char resp[512];

    for (int i = 0; i < cfg->ops; i++) {
        int key_id = rand_r(&seed) % KEY_POOL_SIZE;
        int pick   = rand_r(&seed) % 100;

        int len;
        if (pick < cfg->read_pct) {
            len = snprintf(cmd, sizeof(cmd), "GET k%d\n", key_id);
        } else {
            int val_id = rand_r(&seed) % 100000;
            len = snprintf(cmd, sizeof(cmd), "PUT k%d v%d\n", key_id, val_id);
        }
        if (write_all(fd, cmd, (size_t)len) < 0) break;
        if (read_line(fd, resp, sizeof(resp)) < 0) break;
    }

    /* Polite shutdown. We do not require the BYE reply to be readable. */
    write_all(fd, "QUIT\n", 5);
    close(fd);
    return NULL;
}

static void usage(const char *prog) {
    fprintf(stderr,
        "usage: %s <host> <port> <num_clients> <ops_per_client> <read_pct>\n",
        prog);
}

int main(int argc, char **argv) {
    if (argc != 6) {
        usage(argv[0]);
        return 1;
    }

    const char *host    = argv[1];
    int port            = atoi(argv[2]);
    int num_clients     = atoi(argv[3]);
    int ops_per_client  = atoi(argv[4]);
    int read_pct        = atoi(argv[5]);

    if (port <= 0 || num_clients < 1 || ops_per_client < 1 ||
        read_pct < 0 || read_pct > 100) {
        usage(argv[0]);
        return 1;
    }

    /* Pre-populate the key pool so GETs actually hit. We open one warm-up
     * connection and PUT every key once before the timed run starts. */
    int warmup_fd = connect_to(host, port);
    if (warmup_fd < 0) {
        fprintf(stderr, "bench_client: warmup connect failed\n");
        return 1;
    }
    for (int i = 0; i < KEY_POOL_SIZE; i++) {
        char cmd[64], resp[64];
        int n = snprintf(cmd, sizeof(cmd), "PUT k%d warm\n", i);
        if (write_all(warmup_fd, cmd, (size_t)n) < 0) break;
        if (read_line(warmup_fd, resp, sizeof(resp)) < 0) break;
    }
    write_all(warmup_fd, "QUIT\n", 5);
    close(warmup_fd);

    /* Spawn the worker threads with their own seeds. */
    pthread_t *tids = malloc(sizeof(pthread_t) * (size_t)num_clients);
    client_arg_t *args = malloc(sizeof(client_arg_t) * (size_t)num_clients);
    if (tids == NULL || args == NULL) {
        perror("malloc");
        return 1;
    }

    struct timespec t0, t1;
    clock_gettime(CLOCK_MONOTONIC, &t0);

    for (int i = 0; i < num_clients; i++) {
        args[i].host     = host;
        args[i].port     = port;
        args[i].ops      = ops_per_client;
        args[i].read_pct = read_pct;
        args[i].seed     = (unsigned)(time(NULL) ^ (unsigned)(i * 2654435761u));
        if (pthread_create(&tids[i], NULL, client_main, &args[i]) != 0) {
            perror("pthread_create");
            return 1;
        }
    }
    for (int i = 0; i < num_clients; i++) {
        pthread_join(tids[i], NULL);
    }

    clock_gettime(CLOCK_MONOTONIC, &t1);
    double elapsed = (double)(t1.tv_sec - t0.tv_sec) +
                     (double)(t1.tv_nsec - t0.tv_nsec) / 1e9;
    long total_ops = (long)num_clients * (long)ops_per_client;
    double throughput = (double)total_ops / elapsed;

    printf("clients=%d ops_per_client=%d read_pct=%d\n",
           num_clients, ops_per_client, read_pct);
    printf("total_ops=%ld elapsed_s=%.3f throughput=%.0f ops/s\n",
           total_ops, elapsed, throughput);

    free(tids);
    free(args);
    return 0;
}
