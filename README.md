# MemKV

A high-performance, thread-safe in-memory cache server with HTTP API interface, built in C++. This cache engine implements LRU (Least Recently Used) eviction policy with automatic TTL (Time-To-Live) expiration support.

## Table of Contents
- [Features](#features)
- [Architecture](#architecture)
- [Methodology](#methodology)
- [Project Structure](#project-structure)
- [Implementation Details](#implementation-details)
- [API Endpoints](#api-endpoints)
- [Building the Project](#building-the-project)
- [Usage](#usage)
- [Technical Specifications](#technical-specifications)

## Features

- **Thread-Safe Operations**: All cache operations are protected with mutex locks for concurrent access
- **LRU Eviction Policy**: Automatically evicts least recently used items when capacity is reached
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
│  LRU + TTL + Thread Safety      │  ← Core Features
├─────────────────────────────────┤
│   Data Structures (STL)         │  ← Storage Layer
└─────────────────────────────────┘
```

## Methodology

### 1. **Design Phase**
- Identified core requirements: fast access, automatic eviction, expiration, and thread safety
- Chose LRU as the eviction strategy for optimal cache hit rates
- Decided on HTTP REST API for platform-independent access
- Selected JSON for flexible data storage

### 2. **Data Structure Selection**

#### Cache Storage
- **`std::unordered_map<std::string, json>`**: O(1) average-case lookup for cache entries
- **`std::unordered_map<std::string, time_point>`**: Tracks expiration times for each key
- **`std::list<std::string>`**: Maintains LRU order (doubly-linked list for O(1) insertion/deletion)
- **`std::unordered_map<std::string, iterator>`**: Maps keys to their position in LRU list for O(1) access

#### Synchronization
- **`std::mutex`**: Ensures thread-safe operations across all cache methods

### 3. **Algorithm Implementation**

#### LRU Cache Algorithm
```
1. On GET/SET: Move accessed key to front of LRU list
2. On capacity overflow: Remove key from back of list (least recently used)
3. Maintain O(1) access time using iterator mapping
```

#### TTL Management
```
1. Set expiration on each write using ttl_seconds (default 300 seconds)
2. Check expiration on GET operations
3. Background thread runs every 1 second to clean expired entries
```

### 4. **Thread Safety Strategy**
- Single mutex (`mtx`) protects all shared data structures
- Lock guard pattern (`std::lock_guard`) ensures automatic lock release
- All public methods acquire lock before any operation
- Private helper methods assume caller holds the lock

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

**`void set(const std::string &key, const json &value)`**
- Stores a key-value pair in the cache
- Resets expiration using the requested TTL or the five-minute default
- Updates LRU order (moves to front)
- Triggers eviction if capacity exceeded

**`std::optional<json> get(const std::string &key)`**
- Retrieves value for given key
- Returns `std::nullopt` if key doesn't exist or has expired
- Updates LRU order on successful retrieval

**`bool del(const std::string& key, std::int8_t mode)`**
- Removes the key and returns whether a live value existed

**`void ttlExpire()`**
- Scans all entries and removes expired ones
- Called periodically by background thread

#### Private Methods

**`bool isExpired(const std::string &key)`**
- Checks if a key has passed its expiration time

**`void touchKey(const std::string &key)`**
- Moves key to front of LRU list
- Updates iterator mapping

**`void evictIfNeeded()`**
- Removes least recently used entries when cache exceeds max_size

### TTL Cleaner Thread

A background thread calls `cache.ttlExpire()` once a second. Shutdown wakes the cleaner and joins it before the cache is destroyed.

### HTTP Server

The server provides a simple REST API:
- **POST /set**: Add or update cache entry
- **GET /get**: Retrieve cache entry
- **DELETE /delete**: Remove a cache entry
- **GET /health**: Check server health status and uptime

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

## Technical Specifications

### Performance Characteristics
- **Set Operation**: O(1) average case
- **Get Operation**: O(1) average case
- **Delete Operation**: O(1) average case
- **Eviction**: O(1) per eviction
- **TTL Cleanup**: O(n) where n = number of entries (runs every 1 second)

### Capacity & Limits
- **Default Max Size**: 100 entries (configurable via constructor)
- **TTL Duration**: Configurable per write, default 300 seconds
- **Cleanup Interval**: 1 second

### Thread Safety
- All public operations are thread-safe
- Single mutex protects all shared state
- Lock-free reads are not implemented (future optimization)

### Dependencies
- **cpp-httplib**: Header-only HTTP server library
- **nlohmann/json**: Header-only JSON library
- **C++ STL**: Standard library containers and threading

## Future Enhancements

Potential improvements for the cache engine:

1. **Additional Eviction Policies**: FIFO
2. **Metrics & Monitoring**: Hit/miss rates, memory usage
3. **Batch Operations**: Set/get multiple keys in one request
4. **Read-Write Locks**: Improve concurrent read performance
5. **Memory Pooling**: Reduce allocation overhead
6. **Compression**: Compress large values
7. **Distributed Cache**: Multi-node support with consistent hashing


## Author

Developed as a demonstration of C++ system programming, data structures, and concurrent programming concepts.

---

**Last Updated**: December 2026
