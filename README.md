# Mini-KV

A multi threaded in memory key value store written in C for CprE 3080
Project 2. The server speaks a small line oriented TCP protocol and
supports GET, PUT (with optional TTL), DEL, STATS, and QUIT. Concurrent
client connections are handled by a fixed worker pool that drains a
bounded FIFO of accepted file descriptors. The hash table is protected
by a single reader writer lock so reads can run in parallel while writes
hold the table exclusively. A background sweeper thread periodically
scans the table and frees expired entries. The optional bonus stage adds
a write ahead log that makes every PUT and DEL durable across restarts.

## Build and Run

The project compiles cleanly with the provided Makefile on the Coover
2061 Linux workstations. Required flags are baked into the Makefile,
including Wall, Wextra, Wpedantic, std c11, O2, and pthread.

To build the server alone, run make. To build the bench client, run
make bench. To build both, run make all. To clean the build, run make
clean.

The server takes four positional arguments. The fourth is optional and
defaults to 500 milliseconds.

    ./kvserver <port> <num_workers> <num_buckets> [sweeper_interval_ms]

A typical run for testing looks like this.

    ./kvserver 9000 8 1024 500

The bench client takes five positional arguments and prints the total
elapsed wall clock time and the overall throughput.

    ./bench_client <host> <port> <num_clients> <ops_per_client> <read_pct>

A typical bench run looks like this.

    ./bench_client 127.0.0.1 9000 16 10000 90

To shut the server down cleanly, send SIGINT with Ctrl C. The main
thread stops accepting, the queue is drained, the workers serve the
last in flight connections, the sweeper finishes its current pass, the
write ahead log is flushed, and every allocation is freed.

## Stage Status

I completed all four required stages and the optional bonus stage.

Stage 1 implements the sequential server with a chained hash table and
the full protocol. Stage 2 adds a fixed worker pool and a bounded work
queue with the classic two condition variable producer consumer pattern.
Stage 3 wraps the table with a single pthread rwlock so reads can run
in parallel and writes hold the table exclusively, and switches the
stats counters to C11 atomics so they are race free outside the table
lock. Stage 4 adds a sweeper thread that wakes every sweeper interval
ms milliseconds, takes the write lock, walks every bucket, frees
expired entries, and decrements the live key count by the number of
entries removed. The bonus stage adds a simple append only write ahead
log. Every successful PUT and DEL writes one record to disk and fsyncs
before the response is sent. On startup the server replays the log,
dropping any TTL records whose deadline has already passed.

There are no known correctness bugs at submission time. Throughput on
heavy write workloads is bounded by the per write fsync that the bonus
stage performs, which is a deliberate durability tradeoff and not a
defect.

## Design Decisions

### Lock Granularity

I used a single table wide pthread rwlock rather than per bucket or
per entry locks. The reasoning is that GET, PUT, and DEL all map to
exactly one bucket, but the rwlock fits the workload better than finer
grained options for three reasons. First, my workload is read heavy.
With 90 percent reads, multiple readers acquire the rwlock in shared
mode and run truly in parallel, which is the common case fast path.
Second, a single lock is impossible to deadlock and the code path is
short and easy to defend. Third, the cost of finer locks is
real. Per bucket locks would need 1024 mutexes, would split the stats
counters across critical sections in awkward ways, and would still need
a global pause to add or remove buckets. My benchmark numbers support
the choice. Throughput tops out near 100k operations per second at 16
clients on the 4 worker configuration and barely changes at 64 clients,
which says the bottleneck is not lock acquisition contention. The lock
is held only briefly for reads, and writes are 10 percent of the load.
Per bucket locking would only help if writes were the dominant case.

### Worker Pool Sizing

I ran the same 16 client 90 percent read workload against the server
configured with 2, 4, 8, and 16 workers. Throughput went from 77550 to
100463 to 112994 to 115853 operations per second. The first doubling
from 2 to 4 workers gave a 30 percent gain. The next doubling from 4 to
8 workers gave a 12 percent gain. The doubling from 8 to 16 workers gave
under 3 percent. This is the classic diminishing returns curve, and the
shape lines up with what theory predicts. Once the worker count exceeds
what is needed to hide the rwlock acquire and TCP round trip latency,
extra workers add scheduling overhead without buying parallelism.
Concretely, eight workers is the sweet spot for my workload on this
hardware. Past that I am paying for context switches and cache pressure
without getting more concurrent useful work done. If I were tuning a
production deployment I would size the pool to roughly the core count
on the machine and adjust based on the read write ratio.

### Sweeper Coordination

The sweeper thread sleeps for the configured interval, wakes up, takes
the table write lock, walks every bucket, removes every entry whose
expires_at is in the past, decrements the live key count by the total
number of entries removed in one atomic operation, and releases the
lock. The first design question is whether to hold the write lock across
the entire scan or sweep one bucket at a time. I chose to hold it for
one full pass because the scan is a single contiguous traversal and the
table is small in absolute terms. With 1024 buckets and short chains a
full pass takes well under a millisecond, so the freeze on foreground
workers is shorter than a typical TCP round trip. Sweeping one bucket
at a time would mean grabbing and releasing the write lock 1024 times
per pass, which adds cost without solving any real problem. The second
design question is the race between an in flight GET and a sweeper
delete on the same expired key. Because GET takes the read lock and the
sweeper takes the write lock, the rwlock serializes them. The GET
either runs entirely before the sweeper deletes the entry, in which
case it returns NOT_FOUND because of the expires_at check inside
kv_get, or it runs entirely after, in which case the entry is gone and
it returns NOT_FOUND because the lookup misses. Either way the client
sees the right answer and there is no tor
