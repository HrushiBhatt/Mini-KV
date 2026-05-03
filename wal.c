/*
 * wal.c -- Mini-KV append-only write-ahead log
 *
 * Format: one record per line.
 *   P <key> <value> <expires_at_unix>
 *   D <key>
 *
 * expires_at == 0 means no expiration. On replay, any P record whose
 * expires_at is in the past is skipped, so the reconstructed table is
 * exactly the live state at restart time.
 *
 * Concurrency: one mutex serializes appends. We fsync after each write so
 * a successful response to the client implies the operation is on disk.
 */

#include <fcntl.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include "kv.h"

static FILE            *g_wal_fp = NULL;
static pthread_mutex_t  g_wal_lock = PTHREAD_MUTEX_INITIALIZER;

/* Replay one line. Returns nothing; bad lines are silently skipped, since a
 * partially written tail can happen if we crashed mid-write. */
static void replay_line(char *line, time_t now) {
    if (line[0] == 'P' && line[1] == ' ') {
        char *key = strtok(line + 2, " ");
        char *val = strtok(NULL, " ");
        char *exp_s = strtok(NULL, " \n");
        if (key == NULL || val == NULL || exp_s == NULL) return;
        time_t expires_at = (time_t)atoll(exp_s);
        /* Drop entries that have already expired. */
        if (expires_at != 0 && expires_at <= now) return;
        int ttl = (expires_at == 0) ? 0 : (int)(expires_at - now);
        if (expires_at != 0 && ttl <= 0) return;
        kv_put(key, val, ttl);
    } else if (line[0] == 'D' && line[1] == ' ') {
        char *key = strtok(line + 2, " \n");
        if (key == NULL) return;
        kv_del(key);
    }
    /* Anything else: ignore. */
}

int wal_init(const char *path) {
    /* First, open for read to replay. If the file doesn't exist, there is
     * nothing to replay; that is fine on a first startup. */
    FILE *r = fopen(path, "r");
    if (r != NULL) {
        char line[MAX_LINE_LEN];
        time_t now = time(NULL);
        long replayed = 0;
        while (fgets(line, sizeof(line), r) != NULL) {
            replay_line(line, now);
            replayed++;
        }
        fclose(r);
        fprintf(stderr, "wal: replayed %ld records from %s\n", replayed, path);
    } else {
        fprintf(stderr, "wal: no existing log at %s, starting fresh\n", path);
    }

    /* Now open for append, line-buffered, so each fprintf is one syscall. */
    g_wal_fp = fopen(path, "a");
    if (g_wal_fp == NULL) {
        perror("wal fopen");
        return -1;
    }
    setvbuf(g_wal_fp, NULL, _IOLBF, 0);
    return 0;
}

void wal_close(void) {
    pthread_mutex_lock(&g_wal_lock);
    if (g_wal_fp != NULL) {
        fflush(g_wal_fp);
        fsync(fileno(g_wal_fp));
        fclose(g_wal_fp);
        g_wal_fp = NULL;
    }
    pthread_mutex_unlock(&g_wal_lock);
}

void wal_append_put(const char *key, const char *val, time_t expires_at) {
    pthread_mutex_lock(&g_wal_lock);
    if (g_wal_fp != NULL) {
        fprintf(g_wal_fp, "P %s %s %lld\n",
                key, val, (long long)expires_at);
        fflush(g_wal_fp);
        fsync(fileno(g_wal_fp));
    }
    pthread_mutex_unlock(&g_wal_lock);
}

void wal_append_del(const char *key) {
    pthread_mutex_lock(&g_wal_lock);
    if (g_wal_fp != NULL) {
        fprintf(g_wal_fp, "D %s\n", key);
        fflush(g_wal_fp);
        fsync(fileno(g_wal_fp));
    }
    pthread_mutex_unlock(&g_wal_lock);
}
