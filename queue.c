/*
 * queue.c -- Mini-KV bounded work queue
 *
 * Classic producer-consumer FIFO of connection fds. One mutex protects the
 * shared state. Two condition variables let producers wait when the queue is
 * full and consumers wait when it is empty. Shutdown is signaled by setting
 * a flag and broadcasting both condvars so every blocked thread wakes up.
 */

#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>

#include "kv.h"

void kv_queue_init(kv_queue_t *q, int capacity) {
    q->slots    = malloc(sizeof(int) * (size_t)capacity);
    if (q->slots == NULL) {
        perror("malloc");
        exit(1);
    }
    q->capacity = capacity;
    q->count    = 0;
    q->head     = 0;
    q->tail     = 0;
    q->shutdown = 0;
    pthread_mutex_init(&q->lock, NULL);
    pthread_cond_init(&q->not_empty, NULL);
    pthread_cond_init(&q->not_full, NULL);
}

void kv_queue_destroy(kv_queue_t *q) {
    free(q->slots);
    q->slots = NULL;
    pthread_mutex_destroy(&q->lock);
    pthread_cond_destroy(&q->not_empty);
    pthread_cond_destroy(&q->not_full);
}

int kv_queue_push(kv_queue_t *q, int fd) {
    pthread_mutex_lock(&q->lock);
    while (q->count == q->capacity && !q->shutdown) {
        pthread_cond_wait(&q->not_full, &q->lock);
    }
    if (q->shutdown) {
        pthread_mutex_unlock(&q->lock);
        return -1;
    }
    q->slots[q->tail] = fd;
    q->tail = (q->tail + 1) % q->capacity;
    q->count++;
    pthread_cond_signal(&q->not_empty);
    pthread_mutex_unlock(&q->lock);
    return 0;
}

int kv_queue_pop(kv_queue_t *q) {
    pthread_mutex_lock(&q->lock);
    while (q->count == 0 && !q->shutdown) {
        pthread_cond_wait(&q->not_empty, &q->lock);
    }
    /* Drain any remaining fds even after shutdown so connections in flight
     * still get served. Only return -1 once the queue is fully empty. */
    if (q->count == 0) {
        pthread_mutex_unlock(&q->lock);
        return -1;
    }
    int fd = q->slots[q->head];
    q->head = (q->head + 1) % q->capacity;
    q->count--;
    pthread_cond_signal(&q->not_full);
    pthread_mutex_unlock(&q->lock);
    return fd;
}

void kv_queue_shutdown(kv_queue_t *q) {
    pthread_mutex_lock(&q->lock);
    q->shutdown = 1;
    pthread_cond_broadcast(&q->not_empty);
    pthread_cond_broadcast(&q->not_full);
    pthread_mutex_unlock(&q->lock);
}
