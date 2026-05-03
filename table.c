/*
 * table.c -- Mini-KV hash table with chaining
 *
 * Stage 1: sequential implementation.
 * Stage 3: rwlock added to protect concurrent access.
 * Stage 4: expires_at field is checked on GET.
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "kv.h"

/* Module-private state. The table itself is hidden from other files. */
static kv_entry_t  **g_buckets     = NULL;
static int           g_num_buckets = 0;
static kv_stats_t    g_stats;
static pthread_rwlock_t g_table_lock;

/* djb2 hash. Cheap, good enough for short ASCII keys. */
static unsigned long hash_key(const char *key) {
    unsigned long h = 5381;
    int c;
    while ((c = (unsigned char)*key++) != 0) {
        h = ((h << 5) + h) + c;
    }
    return h;
}

void kv_table_init(int num_buckets) {
    g_num_buckets = num_buckets;
    g_buckets = calloc((size_t)num_buckets, sizeof(kv_entry_t *));
    if (g_buckets == NULL) {
        perror("calloc");
        exit(1);
    }
    memset(&g_stats, 0, sizeof(g_stats));
    g_stats.start_time = time(NULL);
    pthread_rwlock_init(&g_table_lock, NULL);
}

void kv_table_destroy(void) {
    if (g_buckets == NULL) return;
    for (int i = 0; i < g_num_buckets; i++) {
        kv_entry_t *e = g_buckets[i];
        while (e != NULL) {
            kv_entry_t *next = e->next;
            free(e->key);
            free(e->val);
            free(e);
            e = next;
        }
    }
    free(g_buckets);
    g_buckets = NULL;
    g_num_buckets = 0;
    pthread_rwlock_destroy(&g_table_lock);
}

int kv_get(const char *key, char *out_val, size_t out_cap) {
    unsigned long h = hash_key(key) % (unsigned long)g_num_buckets;
    pthread_rwlock_rdlock(&g_table_lock);
    kv_entry_t *e = g_buckets[h];
    while (e != NULL) {
        if (strcmp(e->key, key) == 0) {
            /* Stage 4: treat expired entries as missing. */
            if (e->expires_at != 0 && e->expires_at <= time(NULL)) {
                pthread_rwlock_unlock(&g_table_lock);
                atomic_fetch_add(&g_stats.misses, 1);
                return -1;
            }
            strncpy(out_val, e->val, out_cap - 1);
            out_val[out_cap - 1] = '\0';
            pthread_rwlock_unlock(&g_table_lock);
            atomic_fetch_add(&g_stats.hits, 1);
            return 0;
        }
        e = e->next;
    }
    pthread_rwlock_unlock(&g_table_lock);
    atomic_fetch_add(&g_stats.misses, 1);
    return -1;
}

int kv_put(const char *key, const char *val, int ttl_seconds) {
    unsigned long h = hash_key(key) % (unsigned long)g_num_buckets;
    pthread_rwlock_wrlock(&g_table_lock);
    kv_entry_t *e = g_buckets[h];

    /* If key already exists, overwrite the value in place. */
    while (e != NULL) {
        if (strcmp(e->key, key) == 0) {
            char *new_val = strdup(val);
            if (new_val == NULL) {
                pthread_rwlock_unlock(&g_table_lock);
                return -1;
            }
            free(e->val);
            e->val = new_val;
            e->expires_at = (ttl_seconds > 0) ? time(NULL) + ttl_seconds : 0;
            pthread_rwlock_unlock(&g_table_lock);
            atomic_fetch_add(&g_stats.puts, 1);
            return 0;
        }
        e = e->next;
    }

    /* Otherwise insert a new entry at the head of the bucket. */
    kv_entry_t *fresh = malloc(sizeof(*fresh));
    if (fresh == NULL) {
        pthread_rwlock_unlock(&g_table_lock);
        return -1;
    }
    fresh->key = strdup(key);
    fresh->val = strdup(val);
    if (fresh->key == NULL || fresh->val == NULL) {
        free(fresh->key);
        free(fresh->val);
        free(fresh);
        pthread_rwlock_unlock(&g_table_lock);
        return -1;
    }
    fresh->expires_at = (ttl_seconds > 0) ? time(NULL) + ttl_seconds : 0;
    fresh->next = g_buckets[h];
    g_buckets[h] = fresh;
    pthread_rwlock_unlock(&g_table_lock);
    atomic_fetch_add(&g_stats.keys, 1);
    atomic_fetch_add(&g_stats.puts, 1);
    return 0;
}

int kv_del(const char *key) {
    unsigned long h = hash_key(key) % (unsigned long)g_num_buckets;
    pthread_rwlock_wrlock(&g_table_lock);
    kv_entry_t **link = &g_buckets[h];
    while (*link != NULL) {
        kv_entry_t *e = *link;
        if (strcmp(e->key, key) == 0) {
            *link = e->next;
            free(e->key);
            free(e->val);
            free(e);
            pthread_rwlock_unlock(&g_table_lock);
            atomic_fetch_add(&g_stats.keys, -1);
            atomic_fetch_add(&g_stats.dels, 1);
            return 0;
        }
        link = &e->next;
    }
    pthread_rwlock_unlock(&g_table_lock);
    return -1;
}

void kv_stats_format(char *out_buf, size_t out_cap) {
    long uptime = (long)(time(NULL) - g_stats.start_time);
    snprintf(out_buf, out_cap,
        "STATS keys=%ld hits=%ld misses=%ld puts=%ld dels=%ld "
        "active_conns=%ld uptime_s=%ld\n",
        atomic_load(&g_stats.keys),
        atomic_load(&g_stats.hits),
        atomic_load(&g_stats.misses),
        atomic_load(&g_stats.puts),
        atomic_load(&g_stats.dels),
        atomic_load(&g_stats.active_conns),
        uptime);
}

void kv_stats_conn_open(void)  { atomic_fetch_add(&g_stats.active_conns,  1); }
void kv_stats_conn_close(void) { atomic_fetch_add(&g_stats.active_conns, -1); }

/* Walk the entire table and remove every expired entry. Acquires the write
 * lock for the duration of one full pass. Called periodically by the
 * sweeper thread. */
void kv_table_sweep_expired(void) {
    pthread_rwlock_wrlock(&g_table_lock);
    time_t now = time(NULL);
    long removed = 0;
    for (int i = 0; i < g_num_buckets; i++) {
        kv_entry_t **link = &g_buckets[i];
        while (*link != NULL) {
            kv_entry_t *e = *link;
            if (e->expires_at != 0 && e->expires_at <= now) {
                *link = e->next;
                free(e->key);
                free(e->val);
                free(e);
                removed++;
            } else {
                link = &e->next;
            }
        }
    }
    pthread_rwlock_unlock(&g_table_lock);
    if (removed > 0) {
        atomic_fetch_add(&g_stats.keys, -removed);
    }
}
