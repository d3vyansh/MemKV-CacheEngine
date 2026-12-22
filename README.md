# MemKV

A thread-safe in-memory cache server written in C++17 with an HTTP API, LFU eviction, per-key expiration and write-ahead logging.

## Table of Contents
- [Features](#features)
- [Architecture](#architecture)
- [Methodology](#methodology)
- [Project Structure](#project-structure)
- [Implementation Details](#implementation-details)
- [API Endpoints](#api-endpoints)
- [Building the Project](#building-the-project)
- [Usage](#usage)
- [Benchmarks](#benchmarks)
- [Technical Specifications](#technical-specifications)

## Features

- **Sharding**: 16 independently locked shards share a global capacity and LFU policy
- **WAL compaction**: The background worker periodically replaces the write history with a snapshot of live entries
- **Write backpressure** bounds queued log records. Optional synchronous writes wait for disk sync before acknowledging the request.
- **LFU eviction** favors recent activity by halving access counts at configurable intervals. The oldest access breaks ties.
- **Metrics**: Inspect hits, misses, hit ratio, evictions, expirations and occupancy at `/metrics`
- **TTL (Time-To-Live)**: Per-key expiration with a five-minute default
- **HTTP REST API**: Easy-to-use REST API for cache operations
- **JSON Support**: Store and retrieve any JSON-serializable data
- **Background TTL Cleaner**: Dedicated thread for periodic cleanup of expired entries
- **Capacity** defaults to 100 entries. Configure the entry and payload limits independently.

## Architecture

The MemKV is built on a layered architecture:

```
┌─────────────────────────────────┐
│      HTTP Server (Port 8080)    │  ← REST API Layer
├─────────────────────────────────┤
│      Cache Manager              │  ← Business Logic
├─────────────────────────────────┤
│  LFU + TTL + Thread Safety      │  ← Core Features
├─────────────────────────────────┤
│   Data Structures (STL)         │  ← Storage Layer
└─────────────────────────────────┘
```

## Methodology

### 1. **Design Phase**
- Identified core requirements: fast access, automatic eviction, expiration, and thread safety
- Track access frequency to retain frequently requested keys
- Decided on HTTP REST API for platform-independent access
- Selected JSON for flexible data storage

### 2. **Data Structure Selection**

#### Cache Storage
- Each shard has a hash table of entries. Each entry stores its JSON value, monotonic expiration time, absolute deadline and LFU rank.
- An ordered map in each shard sorts keys by frequency, then by the sequence number of the last access.
- An indexed min-heap in each shard holds one deadline per key. An overwrite moves the existing deadline in the heap, and removal unlinks it immediately.

#### Synchronization
- Each shard owns a mutex and counters. A shared atomic sequence number orders accesses across shards.
- Shards share the same aging schedule. Before selecting global victims, the cache brings every shard up to the same interval.

### 3. **Algorithm Implementation**

#### LFU Cache Algorithm
```
1. Start new keys at frequency one. On a hit or overwrite, apply any missed aging intervals before incrementing the count.
2. Update the key's frequency and recency in its shard's ordered map.
3. When space runs short, reclaim expired entries and evict the lowest-ranked live keys until both capacity limits are satisfied.
```

#### TTL Management
```
1. Set expiration on each write using ttl_seconds (default 300 seconds)
2. Check expiration on GET operations
3. Once per second, pop due deadlines from each shard until its earliest remaining deadline is in the future
```

### 4. **Thread Safety Strategy**
- Reads and deletes lock the shard selected by the key's hash. Inserts use that same lock and reserve a slot from a global atomic counter. With a byte budget, writes also reserve any increase in payload size.
- When a reservation fails, the writer releases its shard lock, locks all shards in index order, removes expired entries and checks the key again. Only then does it select any necessary global LFU victims. Metrics and snapshots use the same lock order.
- A rejected WAL record releases its reservation. Deletes, expiration, eviction and smaller overwrites return freed capacity. The counters remain shared across all shards, so an uneven key distribution can still use the full cache.
- The TTL cleaner checks one shard at a time. The WAL worker writes queued records in order on a separate thread.

### 5. **HTTP Server Integration**
- Used **cpp-httplib** for lightweight HTTP server implementation
- RESTful design with JSON request/response format
- Runs on port 8080 with binding to all interfaces (0.0.0.0)

## Project Structure

```
MemKV/
├── benchmarks/
│   ├── native_benchmark.cpp  # C++ cache and loopback HTTP comparison
│   └── http_benchmark.py     # Python client for a standalone server
├── include/
│   ├── cache.h
│   ├── recover.h
│   ├── server.h
│   ├── ttl.h
│   └── wal.h
├── src/
│   ├── cache.cpp             # Shards, LFU, TTL heaps and capacity limits
│   ├── main.cpp              # Configuration and startup
│   ├── recover.cpp           # WAL replay and incomplete tail recovery
│   ├── server.cpp            # HTTP routes and shutdown
│   ├── ttl.cpp               # Background expiration and compaction checks
│   └── wal.cpp               # Asynchronous logging and snapshot replacement
├── tests/
│   ├── eviction_recovery.cpp
│   └── http_lifecycle.py
├── third-party/
│   ├── httplib.h
│   └── json.hpp
├── CMakeLists.txt
├── Dockerfile
└── README.md
```

## Implementation Details

### Cache Class

The `Cache` class is the core component with the following key methods:

#### Public Methods

**`Cache::set`**
- Stores a key-value pair in the cache
- Resets expiration using the requested TTL or the five-minute default
- Updates frequency and recency
- Triggers eviction if capacity exceeded

**`std::optional<json> get(const std::string &key)`**
- Retrieves value for given key
- Returns `std::nullopt` if key doesn't exist or has expired
- Updates frequency and recency on successful retrieval

**`bool del(const std::string& key, std::int8_t mode)`**
- Removes the key and returns whether a live value existed

**`void ttlExpire()`**
- Checks the earliest deadline in each shard and removes due entries
- Called periodically by background thread

**`void compact()`**
- Queues a snapshot of live keys in the same order as other writes. The WAL worker finishes pending work on clean shutdown.

### TTL Cleaner Thread

A background thread calls `cache.ttlExpire()` once a second. Shutdown wakes the cleaner and joins it before the cache is destroyed.

### HTTP Server

The server provides a simple REST API:
- **POST /set**: Add or update cache entry
- **GET /get**: Retrieve cache entry
- **DELETE /delete**: Remove a cache entry
- **GET /health**: Check server health status and uptime
- **GET /metrics**: Read cache counters and current size

## API Endpoints

### GET /health
Check the health and uptime of the cache server.

**Response:**
```json
{
  "status": "ok",
  "uptime_seconds": 42
}
```

### GET /metrics

```bash
curl http://localhost:8080/metrics
```

```json
{
  "hits": 80,
  "misses": 20,
  "hit_ratio": 0.8,
  "evictions": 4,
  "expirations": 3,
  "lfu_decay_seconds": 60,
  "lfu_decays": 12,
  "size": 92,
  "capacity": 100,
  "used_bytes": 4812,
  "max_bytes": 1048576,
  "wal_pending_bytes": 0,
  "wal_peak_bytes": 4096,
  "wal_waits": 3,
  "wal_failed": false
}
```

Counters start at zero on each launch. Recovered keys contribute to `size`. Only valid GET lookups contribute to `hit_ratio`, calculated as hits divided by total lookups, or zero before the first lookup. Reading an expired key counts as a miss. Each expired key counts once, whether discovered by a request or by background cleanup. Explicit deletes leave the eviction counter unchanged.

The endpoint removes due entries before reporting live counts. `used_bytes` includes the UTF-8 bytes of each key and the compact JSON encoding of its value. `max_bytes` is the configured budget, with zero indicating no byte limit.

`lfu_decay_seconds` reports the configured interval. `lfu_decays` counts live frequency counters reduced since startup. A single catch-up pass counts each affected key once, even after several missed intervals. Restoring a saved frequency during recovery does not increment this counter.

`wal_pending_bytes` includes records in the worker's current batch. `wal_peak_bytes` records the high-water mark since startup. `wal_waits` counts writes that had to wait for queue space. `wal_failed` signals a failed writer. Cache and WAL counters are sampled separately.

### POST /set
Supply a nonempty string `key` and any JSON `value`, including `null`. Optional `ttl_seconds` accepts whole numbers from 1 through 2147483647. Each write resets the TTL to the supplied duration or 300 seconds when omitted.

**Request:**
```json
{
  "key": "user:123",
  "value": {"name": "John Doe", "age": 30},
  "ttl_seconds": 60
}
```

**Response:**
```json
{
  "status": "ok"
}
```

### GET /get

Use `GET /get?key=user%3A123`. Existing clients can also send a JSON body such as `{"key":"user:123"}`. The query parameter takes precedence.

**Response (found):**
```json
{
  "status": "ok",
  "value": {"name": "John Doe", "age": 30}
}
```

**HTTP 404 for missing or expired keys**
```json
{
  "status": "not_found"
}
```

### DELETE /delete

Use `DELETE /delete?key=user%3A123` or supply the key in a JSON body. Deleting a live entry returns HTTP 200 with `{"status":"ok"}`. Missing and expired keys return HTTP 404.

Invalid keys, malformed JSON, missing values and invalid TTLs return HTTP 400 with a JSON error message.
An individual entry that exceeds the entire byte budget returns HTTP 413. The previous value and all other entries stay intact.

## Building the Project

Use CMake 3.20 or newer and a C++17 compiler. On Ubuntu or WSL, install the tools once with `sudo apt install build-essential cmake`. Run these commands from the project root.

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --config Release
ctest --test-dir build -C Release --output-on-failure
```

CTest runs recovery tests with temporary logs. On Unix systems with Python 3, it also runs HTTP and shutdown tests against a local server. To build only the server, add `-DBUILD_TESTING=OFF` to the first command.

## Usage

### Starting the Server

MemKV reads and writes `wal.log` in its working directory. Start from the same directory on subsequent runs to recover the same data.

```bash
cd build
./cache_server
```

With Visual Studio's multi-configuration generator, run `.\Release\cache_server.exe` from the build directory in PowerShell.

The default startup message is `Starting Cache Server on port 8080...`.

Set `PORT` to an integer from 1 through 65535 to use a different port. An invalid or occupied port causes startup to exit with an error. Press Ctrl+C or send SIGTERM on Unix to stop accepting requests, finish active work, stop the cleaner and drain the WAL queue.

### Running with Docker

From the project root, build a Release image and start it with a named volume for the WAL.

```bash
docker build -t memkv .
docker run --rm -p 127.0.0.1:8080:8080 -v memkv-data:/data -e MEMKV_CAPACITY=10000 memkv
```

The Ubuntu 24.04 runtime uses UID and GID 10001. If you bind-mount a host directory at `/data`, make it writable by that user.

### Limiting entries and payload bytes

`MEMKV_CAPACITY` sets the global entry limit. It defaults to 100 and must be a positive decimal integer. Replay applies the current limits, so restarting with a smaller capacity may evict recovered entries. Check `/metrics` for the active limits and occupancy.

Set `MEMKV_MAX_BYTES` to a nonnegative decimal integer. This example starts MemKV with room for up to 10,000 entries and a 64 MiB payload budget from the Linux build directory.

```bash
MEMKV_CAPACITY=10000 MEMKV_MAX_BYTES=67108864 ./cache_server
```

Leaving the variable unset or setting it to zero disables the byte limit. The entry limit still applies. For example, the key `a` and the JSON string `"abc"` cost six bytes including the two JSON quotes. Process memory also includes JSON objects, indexes, allocator overhead, request buffers and the WAL queue.

Growing a value protects that key from eviction. MemKV reclaims expired entries first, then records all necessary LFU victims in the same WAL record as the write. Recovery recalculates the byte counts under the current budget. When a smaller budget excludes a previously stored value, replay also removes any earlier version of that key.

### LFU aging

By default, MemKV halves access counts every 60 seconds, rounding down with a minimum of one. For example, a key at eight drops to four after one interval without access. A key at one that gets four new hits then reaches five and survives eviction ahead of the older key. Aging preserves the original access order for ties and leaves TTL deadlines unchanged.

Set `MEMKV_LFU_DECAY_SECONDS` to a whole number from 0 through 2147483647. Zero disables aging. To halve counts every five minutes, start the server from the Linux build directory with the following command.

```bash
MEMKV_LFU_DECAY_SECONDS=300 ./cache_server
```

The cleaner checks one shard at a time. A hit or write can also perform overdue work under its shard lock. Global eviction and compaction catch up all shards before comparing or saving ranks. The ordered index lets MemKV skip keys at frequency one. Each higher count requires a rank update, which can delay requests at an interval boundary.

In three local Release trials on WSL2 with 100,000 live keys, one due cleaner pass took a median **0.21 ms** when all counts were one, **1.00 ms** with 1,000 counts at two and **45.66 ms** with all counts at two. Each trial used a fresh cache, a one-second interval, no expired entries and no concurrent requests. These timings cover the whole pass across 16 shards.

### WAL backpressure and durability

| Variable | Default | Accepted values |
| --- | --- | --- |
| `MEMKV_WAL_QUEUE_BYTES` | `8388608` (8 MiB) | Positive decimal integer |
| `MEMKV_WAL_SYNC` | `async` | `async` or `always` |

```bash
MEMKV_WAL_QUEUE_BYTES=4194304 MEMKV_WAL_SYNC=always ./cache_server
```

The queue limit covers serialized SET and DEL records including newlines, deadlines and any evicted keys. A record larger than the entire limit returns HTTP 413 before applying the mutation. If there is temporarily too little space, the writer waits until the background worker finishes a batch. Snapshots are limited separately to one queued or in progress. Snapshot copies, request buffers, records awaiting admission and allocation overhead use additional memory.

- **Async** acknowledges a mutation after enqueueing it and applying it to the cache. The worker flushes each batch to the operating system. A process crash can lose queued records and a power failure can also lose flushed data.
- **Always** waits for the worker to flush and sync the batch using `fsync` on POSIX or `_commit` on Windows before applying the mutation and returning success. Concurrent writes can share one sync. Durability depends on the filesystem and storage device honoring the sync request.

Both waits occur under the relevant cache locks. A slow disk can delay reads of the same shard. A write that needs the global capacity check can hold all shards while waiting. A failed writer wakes waiting requests, marks `wal_failed` and rejects subsequent log writes with HTTP 500. Previously acknowledged asynchronous writes may be lost. A failed sync can leave a record on disk even if the request failed.

### Recovery after a crash

At startup MemKV replays JSON records and older space-delimited records. A write with an expiration timestamp keeps its original deadline. Older records without an expiration timestamp receive a five-minute TTL on replay.

With aging enabled, overwrites and snapshots save counts above one with the wall-clock time of the last aging boundary (`lfu_at_ms`). Recovery applies whole elapsed intervals using the current setting, including time offline. Older records without aging timestamps remain readable. The running cache uses a monotonic clock and starts a new interval schedule on launch. The extra metadata costs roughly 40 bytes per overwrite for small counts and counts toward the WAL record limit.

MemKV removes an incomplete final write that lacks a newline. It preserves a complete final record missing only the newline and adds the separator before the next write. A malformed newline-terminated record stops startup and reports its line number. Keep a copy of the log before repairing that line.

### WAL compaction

The cleaner checks for at least 1 MiB of log growth once per second. The existing file size counts toward the first check. MemKV briefly locks all shards to copy the live values, absolute deadlines, frequencies and access order into the WAL queue. This temporarily uses memory proportional to the live data.

The writer stages one JSON SET per live key in `wal.log.tmp`, oldest access first. In both modes it syncs and closes the completed file before replacing `wal.log`. POSIX builds sync the parent directory after the rename. Windows builds request a write-through replacement. The worker then appends records queued after the snapshot. Recovery reads only `wal.log`, so a partial staging file is ignored. Compaction preserves LFU order at snapshot time. Reads do not generate log records, so their effects can be lost on restart until an overwrite with aging enabled or a snapshot saves the count.

In a local test, 20,000 writes to 64 integer keys compacted from 1,485,760 bytes to 5,366 bytes. A forced process stop after a subsequent write recovered all 64 expected values.

### Example Usage with curl

**Set a value:**
```bash
curl -X POST http://localhost:8080/set \
  -H "Content-Type: application/json" \
  -d '{"key": "user:1", "value": {"name": "Alice", "email": "alice@example.com"}}'
```

**Get a value:**
```bash
curl 'http://localhost:8080/get?key=user%3A1'
```

**Delete a value**
```bash
curl -X DELETE 'http://localhost:8080/delete?key=user%3A1'
```

## Benchmarks

### Comparing one lock with 16 locks

Build the optional C++ benchmark from the repository root. The arguments select the layer, total operations per trial and repetitions. Each command prints CSV, including throughput and p50, p95 and p99 latency in microseconds.

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DMEMKV_BUILD_BENCHMARKS=ON
cmake --build build --config Release
ctest --test-dir build -C Release --output-on-failure
./build/memkv_benchmark core 60000 3 > build/native-core.csv
./build/memkv_benchmark http 10000 3 > build/native-http.csv
```

Both configurations use the same executable, 16 hash partitions, LFU indexes, TTL heaps and global capacity. One uses a shared mutex for all partitions. The other uses one mutex per partition, as in the production server. The benchmark alternates which configuration runs first across repetitions.

- `core` calls the cache directly. Writes use the replay path to skip WAL enqueueing. The TTL cleaner is off.
- `http` runs the same HTTP routes and cleaner as the server, with a temporary WAL and one C++ keep-alive client per worker on loopback. Timing includes response parsing and validation. Writes are asynchronous and the final log drain is outside the timed interval.

Each trial starts with 1,024 integer keys, no byte limit and 100 warm-up reads of one key. Workers split a fixed-seed trace and start together. Each has one operation outstanding at a time.

| Workload | Operations |
| --- | --- |
| `read` | Uniform GET hits |
| `mixed` | 80% uniform GET hits and 20% overwrites |
| `overwrite` | SET existing keys to their original values |
| `insert` | SET unique new keys with enough capacity for all of them |
| `evict` | SET unique new keys at capacity, evicting one key per write |
| `hot` | 90% of reads target one key, the rest are uniform |

### Insert concurrency with shared capacity

This comparison holds the lock layout fixed at 16 shards and eight workers. The baseline is `a4dc86d`, which took all shard locks on each new key. The updated build reserves space while holding only the target shard lock when capacity allows. Both builds use the same Release settings and native benchmark on the WSL2 machine described below.

Run each command three times per build, alternating which build goes first. Select the rows with `workers=8` and `locks=16`. The table reports medians of per-trial throughput and p99 latency. The HTTP runs use the default asynchronous WAL.

```bash
./build/memkv_benchmark core 30000 1
./build/memkv_benchmark http 4000 1
```

| Layer | Workload | Before ops/s | After ops/s | Ratio | Before p99 (µs) | After p99 (µs) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| core | read | 2,911,463 | 3,219,348 | 1.11× | 38.0 | 34.6 |
| core | mixed | 2,962,143 | 2,785,100 | 0.94× | 38.0 | 37.9 |
| core | overwrite | 2,514,237 | 2,826,485 | 1.12× | 45.8 | 38.9 |
| core | insert | 317,180 | 1,855,206 | 5.85× | 431.7 | 51.0 |
| core | evict | 406,652 | 409,743 | 1.01× | 361.1 | 404.0 |
| core | hot | 2,253,335 | 2,018,218 | 0.90× | 51.8 | 51.2 |
| http | read | 57,392 | 63,568 | 1.11× | 351.5 | 564.1 |
| http | mixed | 62,711 | 55,018 | 0.88× | 270.4 | 324.5 |
| http | overwrite | 50,423 | 44,614 | 0.88× | 609.9 | 653.6 |
| http | insert | 29,997 | 48,681 | 1.62× | 1023.1 | 674.1 |
| http | evict | 36,227 | 38,124 | 1.05× | 981.8 | 653.4 |
| http | hot | 68,251 | 66,397 | 0.97× | 403.1 | 322.7 |

With spare capacity, insert throughput increased 5.85× in the cache and 1.62× over HTTP. At capacity, global LFU selection still serializes inserts. Core eviction throughput stayed within 1% of baseline and p99 increased from 361 to 404 µs.

These are short local trials. HTTP insert throughput ranged from 23,489 to 42,949 requests/s before the change and 46,400 to 48,683 after it. Mixed traffic and overwrites had lower HTTP medians, with overlapping trial ranges. Rerun on the target hardware before using the numbers for capacity planning.

### Earlier lock comparison

Measured at `9a06b22` before the WAL queue limit, on an Intel Core Ultra 7 255H, Ubuntu on WSL2 with 16 logical CPUs, GCC 15.2, Release (`-O3`). Each cell below divides median throughput with 16 locks by median throughput with one lock across three trials. Values above 1 favor sharding. Compare within each layer. The HTTP clients and server share the machine, and the server's 15 request threads can queue work at higher concurrency.

| Layer | Workload | 1 worker | 2 | 4 | 8 | 16 | 32 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| core | read | 1.11× | 1.40× | 2.35× | 3.68× | 4.97× | 5.07× |
| core | mixed | 0.93× | 1.39× | 3.16× | 4.35× | 6.25× | 7.39× |
| core | overwrite | 0.94× | 1.23× | 2.73× | 4.16× | 6.15× | 6.60× |
| core | insert | 0.76× | 0.68× | 1.02× | 1.15× | 1.57× | 1.61× |
| core | evict | 0.67× | 0.79× | 0.81× | 1.08× | 1.47× | 1.44× |
| core | hot | 0.83× | 1.08× | 0.96× | 1.13× | 1.06× | 1.22× |
| http | read | 1.08× | 1.07× | 1.11× | 1.01× | 1.11× | 0.94× |
| http | mixed | 0.89× | 0.87× | 1.14× | 0.97× | 1.78× | 2.31× |
| http | overwrite | 1.05× | 1.12× | 1.01× | 1.45× | 3.19× | 3.80× |
| http | insert | 0.95× | 0.91× | 1.04× | 0.88× | 0.85× | 1.04× |
| http | evict | 0.80× | 0.99× | 1.11× | 0.84× | 1.05× | 0.90× |
| http | hot | 0.99× | 0.92× | 1.08× | 0.88× | 1.03× | 1.07× |

Median throughput and median per-trial p99 at **eight workers**

| Layer | Workload | 1 lock ops/s | 16 locks ops/s | 1 lock p99 (µs) | 16 locks p99 (µs) |
| --- | --- | ---: | ---: | ---: | ---: |
| core | read | 683,699 | 2,519,157 | 118.5 | 46.9 |
| core | mixed | 482,866 | 2,099,876 | 142.4 | 56.2 |
| core | overwrite | 529,125 | 2,199,566 | 138 | 46.8 |
| core | insert | 281,743 | 324,886 | 243.1 | 421 |
| core | evict | 277,883 | 301,387 | 228.9 | 464.9 |
| core | hot | 1,407,632 | 1,596,536 | 73.2 | 65.9 |
| http | read | 61,165 | 61,547 | 293.4 | 277.6 |
| http | mixed | 50,887 | 49,178 | 400.4 | 417.3 |
| http | overwrite | 33,921 | 49,286 | 721.4 | 386.1 |
| http | insert | 33,107 | 29,161 | 776.5 | 773.9 |
| http | evict | 36,977 | 31,245 | 636.3 | 870.6 |
| http | hot | 66,309 | 58,619 | 233.3 | 307.2 |

### Reading the results

- Uniform reads at eight workers reached 3.68× the single-lock throughput in the cache and 1.01× over HTTP. The HTTP difference was smaller than the trial-to-trial variation. The tests do not isolate the cost of each HTTP component or establish whether the old Python client was the bottleneck.
- Overwrites of existing keys can proceed on separate shards. At eight workers, throughput increased 4.16× in the cache and 1.45× over HTTP. Concentrating reads on one key leaves most requests contending on the same shard.
- In this earlier build every new key took all shard locks. At eight workers with spare capacity, cache insert p99 rose from 243 to 421 µs when switching from one lock to 16. This motivated the reservation change.
- These ratios compare layouts at equal concurrency. Even the sharded cache handled more uniform reads with one worker than with eight. Each hit updates LFU state and a shared sequence counter. The results measure contention under these workloads and do not establish linear scaling.

### Standalone Python client

The original Python 3 benchmark launches a fresh server with a temporary WAL for each row. It checks HTTP responses and GET counts for reads and 80/20 traffic over 64 existing keys.

```bash
python3 benchmarks/http_benchmark.py build/cache_server --requests 40000 --clients 1 4 8
```

## Technical Specifications

### Performance Characteristics
- Hash lookups average O(1). LFU bookkeeping takes O(log m) for m entries in the selected shard. JSON copying and serialization also depend on payload size.
- Idle cleanup checks one deadline per shard. Inserting, updating or removing a deadline costs O(log m) for m entries in its shard.
- A due LFU aging pass takes O((h + 1) log(m + 1)) per nonempty shard, where h counts entries with frequency above one. Missed intervals are applied in one pass.

### Capacity & Limits
- **Entry limit** defaults to 100. Set `MEMKV_CAPACITY` or pass the first `Cache` constructor argument.
- **Payload budget**: `MEMKV_MAX_BYTES` or the second `Cache` constructor argument, default 0
- **TTL Duration**: Configurable per write, default 300 seconds
- **Cleanup Interval**: 1 second

### Thread Safety
- All public operations are thread-safe
- Each GET updates its shard's LFU index under the shard lock.

### Dependencies
- **cpp-httplib**: Header-only HTTP server library
- **nlohmann/json**: Header-only JSON library
- **C++ STL**: Standard library containers and threading

## Future Enhancements

Potential improvements for the cache engine:

1. **Additional Eviction Policies**: FIFO
2. **Batch Operations**: Set/get multiple keys in one request
3. Reduce lock hold time during eviction while preserving global LFU ordering.
4. **Memory Pooling**: Reduce allocation overhead
5. **Compression**: Compress large values
6. **Distributed Cache**: Multi-node support with consistent hashing


## Author

Developed as a demonstration of C++ system programming, data structures, and concurrent programming concepts.

---

**Last Updated**: December 2026
