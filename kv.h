/*
 * kv.h -- Mini-KV server: shared declarations
 *
 * Project 2, CprE 3080, Spring 2026
 *
 * You may modify this file. It is provided as a starting point, not a rigid
 * interface. If your design benefits from additional fields or types, add them.
 */
#ifndef KV_H
#define KV_H

#include <stddef.h>
#include <stdint.h>
#include <time.h>
#include <pthread.h>
#include <stdatomic.h>

/* -------- Protocol constants (do NOT change) ---------------------------- */

#define MAX_KEY_LEN    256
#define MAX_VAL_LEN    256
#define MAX_LINE_LEN   (MAX_KEY_LEN + MAX_VAL_LEN + 64)  /* + command + ttl */

/* Response strings. Each response is one line ending in '\n'. */
#define RESP_OK        "OK\n"
#define RESP_BYE       "BYE\n"
#define RESP_NOTFOUND  "NOT_FOUND\n"

/* -------- Your types go here -------------------------------------------- */

/*
 * TODO (Stage 1): Define your hash-table entry and bucket types.
 *
 * TODO (Stage 2): Define your work-queue type (bounded FIFO of int fds).
 *
 * TODO (Stage 3): Add an rwlock to your table type.
 *
 * TODO (Stage 4): Add expiration timestamp to entries; declare the sweeper
 *                 thread function.
 */

/* Hash-table entry. One of these per key. Buckets are singly linked lists. */
typedef struct kv_entry {
    char             *key;
    char             *val;
    time_t            expires_at;   /* 0 means never expires (Stage 4) */
    struct kv_entry  *next;
} kv_entry_t;

/* Server statistics. Counters are updated under the table lock in Stage 1
 * and made thread-safe in Stage 3. */
typedef struct kv_stats {
    _Atomic long  keys;
    _Atomic long  hits;
    _Atomic long  misses;
    _Atomic long  puts;
    _Atomic long  dels;
    _Atomic long  active_conns;
    time_t        start_time;
} kv_stats_t;

/* Bounded FIFO of connection file descriptors. The main accept loop pushes
 * fds; worker threads pop them. Stage 2: producer-consumer with one mutex
 * and two condition variables. */
typedef struct kv_queue {
    int             *slots;          /* circular buffer of fds   */
    int              capacity;
    int              count;
    int              head;           /* next slot to pop         */
    int              tail;           /* next slot to push        */
    int              shutdown;       /* set by main on Ctrl-C    */
    pthread_mutex_t  lock;
    pthread_cond_t   not_empty;
    pthread_cond_t   not_full;
} kv_queue_t;

/* -------- Function prototypes you will likely want ---------------------- */

/* Protocol / connection handling (Stage 1) */
void handle_client(int conn_fd);        /* loop: read line, parse, reply */

/* Hash-table operations (Stage 1, made thread-safe in Stage 3). */
void kv_table_init(int num_buckets);
void kv_table_destroy(void);

/* Return 0 on success and copy value into out_val. Return -1 on miss. */
int  kv_get(const char *key, char *out_val, size_t out_cap);

/* Insert or overwrite key. ttl_seconds == 0 means no expiration. */
int  kv_put(const char *key, const char *val, int ttl_seconds);

/* Return 0 on success, -1 if key not present. */
int  kv_del(const char *key);

/* Format a STATS line into out_buf. */
void kv_stats_format(char *out_buf, size_t out_cap);

/* Bump active connection count up or down. */
void kv_stats_conn_open(void);
void kv_stats_conn_close(void);

/* Work queue operations (Stage 2). */
void kv_queue_init(kv_queue_t *q, int capacity);
void kv_queue_destroy(kv_queue_t *q);

/* Block if the queue is full. Returns 0 on success, -1 if shut down. */
int  kv_queue_push(kv_queue_t *q, int fd);

/* Block if the queue is empty. Returns fd >= 0 on success, -1 if shut down. */
int  kv_queue_pop(kv_queue_t *q);

/* Wake all blocked threads so they can observe the shutdown flag. */
void kv_queue_shutdown(kv_queue_t *q);

/* Sweeper thread (Stage 4). */
void *sweeper_main(void *arg);

/* Walk every bucket and free expired entries. Called by the sweeper while
 * holding the table write lock. */
void  kv_table_sweep_expired(void);

/* Set by kvserver.c on shutdown so the sweeper can exit its sleep loop. */
extern volatile int g_sweeper_stop;

/* Write-ahead log (Bonus stage). */
int  wal_init(const char *path);
void wal_close(void);
void wal_append_put(const char *key, const char *val, time_t expires_at);
void wal_append_del(const char *key);

#endif /* KV_H */
