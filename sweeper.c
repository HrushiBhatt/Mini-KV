/*
 * sweeper.c -- Mini-KV background expiration thread
 *
 * One sweeper thread runs for the lifetime of the server. Every
 * sweeper_interval_ms milliseconds it wakes up, asks the table to walk all
 * buckets, and frees entries whose expires_at has passed. On shutdown the
 * main thread sets g_sweeper_stop and the sweeper exits at its next wake.
 */

#include <time.h>
#include <stddef.h>

#include "kv.h"

/* Set to 1 by main on Ctrl-C. The sweeper checks it after each nap. */
volatile int g_sweeper_stop = 0;

/* Argument struct passed in via pthread_create. */
typedef struct sweeper_arg {
    int interval_ms;
} sweeper_arg_t;

void *sweeper_main(void *arg) {
    sweeper_arg_t *cfg = (sweeper_arg_t *)arg;
    int interval_ms = cfg->interval_ms;

    /* Convert milliseconds to a timespec for nanosleep. */
    struct timespec nap;
    nap.tv_sec  = interval_ms / 1000;
    nap.tv_nsec = (long)(interval_ms % 1000) * 1000000L;

    while (!g_sweeper_stop) {
        nanosleep(&nap, NULL);
        if (g_sweeper_stop) break;
        kv_table_sweep_expired();
    }
    return NULL;
}
