/*
 * protocol.c -- Mini-KV per-connection request loop
 *
 * Reads one line at a time from a connected socket, parses the command,
 * dispatches to the kv_table, and writes back a single line.
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <sys/socket.h>
#include <time.h>

#include "kv.h"

/* Read one '\n' terminated line from fd into buf. Strips the trailing newline
 * and any '\r'. Returns line length on success, 0 on clean disconnect, -1 on
 * error or oversized line. */
static ssize_t read_line(int fd, char *buf, size_t cap) {
    size_t pos = 0;
    while (pos < cap - 1) {
        char c;
        ssize_t n = read(fd, &c, 1);
        if (n == 0) {
            if (pos == 0) return 0;
            break;
        }
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (c == '\n') break;
        buf[pos++] = c;
    }
    /* Strip trailing carriage return for CRLF clients. */
    if (pos > 0 && buf[pos - 1] == '\r') pos--;
    buf[pos] = '\0';
    return (ssize_t)pos;
}

/* Send a complete buffer, retrying on partial writes and EINTR. */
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

static void send_error(int fd, const char *msg) {
    char buf[128];
    snprintf(buf, sizeof(buf), "ERROR %s\n", msg);
    write_all(fd, buf, strlen(buf));
}

/* Dispatch a single parsed command line. Returns 1 to keep going, 0 to quit. */
static int dispatch(int fd, char *line) {
    /* Empty line: ignore but stay connected. */
    if (line[0] == '\0') return 1;

    char *cmd = strtok(line, " ");
    if (cmd == NULL) return 1;

    if (strcmp(cmd, "GET") == 0) {
        char *key = strtok(NULL, " ");
        char *extra = strtok(NULL, " ");
        if (key == NULL || extra != NULL || strlen(key) > MAX_KEY_LEN) {
            send_error(fd, "bad GET");
            return 1;
        }
        char val[MAX_VAL_LEN + 1];
        if (kv_get(key, val, sizeof(val)) == 0) {
            char out[MAX_LINE_LEN];
            snprintf(out, sizeof(out), "VALUE %s\n", val);
            write_all(fd, out, strlen(out));
        } else {
            write_all(fd, RESP_NOTFOUND, strlen(RESP_NOTFOUND));
        }
        return 1;
    }

    if (strcmp(cmd, "PUT") == 0) {
        char *key = strtok(NULL, " ");
        char *val = strtok(NULL, " ");
        char *ttl_s = strtok(NULL, " ");
        char *extra = strtok(NULL, " ");
        if (key == NULL || val == NULL || extra != NULL ||
            strlen(key) > MAX_KEY_LEN || strlen(val) > MAX_VAL_LEN) {
            send_error(fd, "bad PUT");
            return 1;
        }
        int ttl = 0;
        if (ttl_s != NULL) {
            ttl = atoi(ttl_s);
            if (ttl <= 0) {
                send_error(fd, "bad TTL");
                return 1;
            }
        }
        if (kv_put(key, val, ttl) == 0) {
            time_t expires_at = (ttl > 0) ? time(NULL) + ttl : 0;
            wal_append_put(key, val, expires_at);
            write_all(fd, RESP_OK, strlen(RESP_OK));
        } else {
            send_error(fd, "PUT failed");
        }
        return 1;
    }

    if (strcmp(cmd, "DEL") == 0) {
        char *key = strtok(NULL, " ");
        char *extra = strtok(NULL, " ");
        if (key == NULL || extra != NULL || strlen(key) > MAX_KEY_LEN) {
            send_error(fd, "bad DEL");
            return 1;
        }
        if (kv_del(key) == 0) {
            wal_append_del(key);
            write_all(fd, RESP_OK, strlen(RESP_OK));
        } else {
            write_all(fd, RESP_NOTFOUND, strlen(RESP_NOTFOUND));
        }
        return 1;
    }

    if (strcmp(cmd, "STATS") == 0) {
        if (strtok(NULL, " ") != NULL) {
            send_error(fd, "bad STATS");
            return 1;
        }
        char out[256];
        kv_stats_format(out, sizeof(out));
        write_all(fd, out, strlen(out));
        return 1;
    }

    if (strcmp(cmd, "QUIT") == 0) {
        write_all(fd, RESP_BYE, strlen(RESP_BYE));
        return 0;
    }

    send_error(fd, "unknown command");
    return 1;
}

void handle_client(int conn_fd) {
    kv_stats_conn_open();
    char line[MAX_LINE_LEN];
    for (;;) {
        ssize_t n = read_line(conn_fd, line, sizeof(line));
        if (n <= 0) break;                  /* disconnect or read error */
        if (!dispatch(conn_fd, line)) break; /* QUIT */
    }
    kv_stats_conn_close();
}
