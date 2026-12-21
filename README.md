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
- [HTTP benchmark](#http-benchmark)
- [Technical Specifications](#technical-specifications)

## Features

- **Sharding**: 16 independently locked shards share a global capacity and LFU policy
- **WAL compaction**: The background worker periodically replaces the write history with a snapshot of live entries
- **LFU Eviction Policy**: Evicts the least frequently used key, breaking ties by recency
- **Metrics**: Inspect hits, misses, hit ratio, evictions, expirations and occupancy at `/metrics`
- **TTL (Time-To-Live)**: Per-key expiration with a five-minute default
- **HTTP REST API**: Easy-to-use REST API for cache operations
- **JSON Support**: Store and retrieve any JSON-serializable data
- **Background TTL Cleaner**: Dedicated thread for periodic cleanup of expired entries
- **Configurable Capacity**: Set maximum cache size (default: 100 entries)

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

#### Synchronization
- Each shard owns a mutex and counters. A shared atomic sequence number orders accesses across shards.

### 3. **Algorithm Implementation**

#### LFU Cache Algorithm
```
1. On each successful GET or SET, increment the key's frequency.
2. Update its position in the shard's ordered map.
3. When full, compare the lowest rank from each shard and evict the global minimum.
```

#### TTL Management
```
1. Set expiration on each write using ttl_seconds (default 300 seconds)
2. Check expiration on GET operations
3. Background thread runs every 1 second to clean expired entries
```

### 4. **Thread Safety Strategy**
- Reads, overwrites and deletes lock the shard selected by the key's hash.
- New keys, explicit LFU eviction, metrics and snapshots lock all shards in index order. This keeps capacity global even when keys cluster in one shard.
- The TTL cleaner scans one shard at a time. The WAL worker writes queued records in order on a separate thread.

### 5. **HTTP Server Integration**
- Used **cpp-httplib** for lightweight HTTP server implementation
- RESTful design with JSON request/response format
- Runs on port 8080 with binding to all interfaces (0.0.0.0)

## Project Structure

```
MemKV/
├── include/
│   ├── cache.h          # Cache class declaration
│   ├── server.h         # HTTP server interface
│   └── ttl.h            # TTL cleaner thread interface
├── src/
│   ├── cache.cpp        # Cache implementation
│   ├── server.cpp       # HTTP server implementation
│   ├── ttl.cpp          # TTL background cleaner
│   └── main.cpp         # Entry point
├── third-party/
│   ├── httplib.h        # cpp-httplib (HTTP server)
│   └── json.hpp         # nlohmann/json (JSON parsing)
├── cache_server.exe     # Compiled executable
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
- Scans all entries and removes expired ones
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
  "size": 92,
  "capacity": 100
}
```

Counters start at zero on each launch. Recovered keys contribute to `size`. Only valid GET lookups contribute to `hit_ratio`, calculated as hits divided by total lookups, or zero before the first lookup. Reading an expired key counts as a miss. Each expired key counts once, whether discovered by a request or by background cleanup. Explicit deletes leave the eviction counter unchanged.

The endpoint checks expiration before reporting the live entry count. This scan holds all shard locks and takes time proportional to the number of entries.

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

### Continuous Health Polling

To continuously poll the health endpoint, use the provided script `poll_health.sh`:

```bash
# Poll default port 8080 every 1 second
./poll_health.sh

# Poll custom port and interval (e.g. port 8081 every 2 seconds)
./poll_health.sh 8081 2
```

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

Run the server from the build directory to keep its `wal.log` separate from the repository's sample log.

```bash
cd build
./cache_server
```

With Visual Studio's multi-configuration generator, run `.\Release\cache_server.exe` from the build directory in PowerShell.

The default startup message is `Starting Cache Server on port 8080...`.

Set `PORT` to an integer from 1 through 65535 to use a different port. An invalid or occupied port causes startup to exit with an error. Press Ctrl+C or send SIGTERM on Unix to stop accepting requests, finish active work, stop the cleaner and drain the WAL queue.

### Recovery after a crash

At startup MemKV replays JSON records and older space-delimited records. A write with an expiration timestamp keeps its original deadline. Older records without a timestamp receive a five-minute TTL on replay.

MemKV removes an incomplete final write that lacks a newline. It preserves a complete final record missing only the newline and adds the separator before the next write. A malformed newline-terminated record stops startup and reports its line number. Keep a copy of the log before repairing that line.

The server acknowledges writes when they enter the WAL queue. A crash can lose recent writes that have yet to reach disk.

### WAL compaction

The cleaner checks for at least 1 MiB of log growth once per second. The existing file size counts toward the first check. MemKV briefly locks all shards to copy the live values, absolute deadlines, frequencies and access order into the WAL queue. This temporarily uses memory proportional to the live data.

The writer stages one JSON SET per live key in `wal.log.tmp`, oldest access first. After closing the completed file it atomically replaces `wal.log`, then appends writes queued after the snapshot. Recovery reads only `wal.log`, so a partial staging file is ignored. Compaction preserves LFU order at snapshot time. Later reads affect live frequencies until the next snapshot.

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

## HTTP benchmark

Run from the project root after building in Release mode. The Python 3 script launches a fresh server on an available port with a temporary WAL for each row. It checks the responses and verifies GET counts against `/metrics`.

```bash
python3 benchmarks/http_benchmark.py build/cache_server --requests 40000 --clients 1 4 8
```

Each client is a separate Python process with one outstanding request and HTTP connection reuse. Each run preloads 64 keys with integer values and warms up with 100 GETs per client. The timed workload cycles through those keys with either all GET hits or 80% GET hits and 20% SET overwrites. Writes use the default asynchronous WAL. Latencies include the loopback HTTP round trip and client-side JSON decoding.

Sample results on an Intel Core Ultra 7 255H, Ubuntu under WSL2, GCC 15.2 with `-O3` and Python 3.14.4. Each cell gives the median of three runs of 40,000 timed requests per row. The client and server shared the same machine.

The baseline is the earlier single-lock build at `45c5bb2`. Latency columns show the sharded build. These workloads exercise reads and overwrites of existing keys. The separate log compaction test above used a larger write history.

| Workload | Clients | Baseline req/s | Sharded req/s | p50 (ms) | p95 (ms) | p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| GET | 1 | 10,219 | 10,789 | 0.076 | 0.160 | 0.234 |
| GET | 4 | 34,848 | 36,475 | 0.105 | 0.158 | 0.207 |
| GET | 8 | 60,909 | 60,324 | 0.127 | 0.176 | 0.218 |
| 80/20 | 1 | 9,593 | 10,253 | 0.089 | 0.157 | 0.236 |
| 80/20 | 4 | 32,690 | 35,117 | 0.108 | 0.162 | 0.207 |
| 80/20 | 8 | 57,222 | 58,876 | 0.130 | 0.183 | 0.227 |

## Technical Specifications

### Performance Characteristics
- Hash lookups average O(1). LFU bookkeeping takes O(log m) for m entries in the selected shard. JSON copying and serialization also depend on payload size.
- The cleaner and metrics endpoint scan all n entries. Expiring keys also requires removing them from the LFU index.

### Capacity & Limits
- **Default Max Size**: 100 entries (configurable via constructor)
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
2. **Memory accounting**: Track the bytes occupied by cached values
3. **Batch Operations**: Set/get multiple keys in one request
4. **Read-Write Locks**: Improve concurrent read performance
5. **Memory Pooling**: Reduce allocation overhead
6. **Compression**: Compress large values
7. **Distributed Cache**: Multi-node support with consistent hashing


## Author

Developed as a demonstration of C++ system programming, data structures, and concurrent programming concepts.

---

**Last Updated**: December 2026
