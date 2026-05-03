# Mini-KV Benchmark Results

## Setup

I ran every benchmark over loopback, with the server on localhost
port 9000. Each run starts from a fresh table and a fresh write-ahead log,
so the timed phase reflects steady-state throughput rather than startup
costs. The bench client first warms up the table by writing all 1000 keys,
then begins its timed loop. Each operation is followed by a full read of
the server reply before the next request goes out, so the throughput
number reflects actual round trips and not just write-buffer absorption.

## Main Workload

Workload was 90 percent reads, 10 percent writes, 10000 ops per client,
server running with 4 workers and 1024 buckets.

| Concurrent Clients | Throughput (ops per second) |
|--------------------|------------------------------|
| 1                  | 49857                        |
| 4                  | 90649                        |
| 16                 | 99798                        |
| 64                 | 98865                        |

## Worker Pool Sweep

For the worker pool design question I held the client load fixed at 16
concurrent benchmark clients (10000 ops each, 90 percent read) and varied
the server worker count.

| Server Workers | Throughput (ops per second) |
|----------------|------------------------------|
| 2              | 77550                        |
| 4              | 100463                       |
| 8              | 112994                       |
| 16             | 115853                       |

## Analysis

The main workload table tells a clear story. Going from 1 client to 4
clients almost doubles throughput, which means the worker pool is being
filled up and the rwlock is letting concurrent reads run in parallel.
After that the curve flattens. Sixteen clients give about the same
throughput as sixty four, which suggests the system is saturated on
something other than client count. The most likely candidates are the
single table wide rwlock, the cost of localhost TCP round trips, and
the disk fsync that the bonus write ahead log performs on every write.
For a 90 percent read workload the lock contention is small but the
fsync on the 10 percent of writes is real and bounded by the local SSD.

The worker sweep table confirms the same picture from the server side.
Two workers cannot keep up with sixteen clients and throughput is held
back by queue blocking. Doubling to four workers raises throughput by
about thirty percent. Doubling again to eight gets a smaller bump, and
moving from eight to sixteen barely moves the number at all. This is
the classic point of diminishing returns, and it lines up with the
intuition that once the rwlock and the network round trip are the
gating factors, adding more worker threads cannot help.

The takeaway is that for this workload the right server configuration
sits around eight workers, with diminishing returns past that and a
clear ceiling near 100k to 115k operations per second on this hardware.
The lock granularity decision and the worker count both have to be
defended against this curve, which I do in the README.