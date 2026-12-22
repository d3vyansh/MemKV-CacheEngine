#include "recover.h"

#include <chrono>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <iostream>
#include <iterator>
#include <stdexcept>
#include <thread>
#include <vector>

namespace fs = std::filesystem;

void checkEvictionRecovery() {
    {
        Cache cache(2);
        cache.set("A", 1, 0);
        cache.set("B", 2, 0);
        cache.get("A");
        cache.set("C", 3, 0);
        if (cache.get("B")) {
            throw std::runtime_error("Expected B to be evicted before restart");
        }
    } // Closing the cache drains the WAL worker.

    Cache restored(2);
    Recover(restored);
    if (restored.get("A") != json(1) || restored.get("B") || restored.get("C") != json(3)) {
        throw std::runtime_error("Expected only A and C after recovery");
    }
}

void checkMixedLogRecovery() {
    std::ofstream("wal.log") << "SET old 1\nSET deleted 2\nDEL deleted\n";
    const std::string key = "cart items\nuser";
    {
        Cache cache(2);
        Recover(cache);
        if (cache.get("deleted") || cache.get("old") != json(1)) {
            throw std::runtime_error("Failed to read the legacy log");
        }
        cache.set(key, 3, 0);
        cache.set(key, 4, 0);
        cache.set("new", 5, 0);
        cache.del("new", 0);
    }
    Cache restored(2);
    Recover(restored);
    if (restored.get("old") || restored.get(key) != json(4) || restored.get("new")) {
        throw std::runtime_error("Failed to replay mixed legacy and JSON records");
    }
}

void checkExpirationRecovery() {
    using namespace std::chrono;
    const auto unixMs = [](system_clock::time_point time) {
        return duration_cast<milliseconds>(time.time_since_epoch()).count();
    };

    std::ofstream("wal.log").close();
    const auto before = system_clock::now();
    {
        Cache cache;
        cache.set("live", 42, 0);
    }
    json record;
    std::ifstream("wal.log") >> record;
    const auto deadline = record.at("expires_at_ms").get<std::int64_t>();
    if (deadline < unixMs(before + minutes(5)) || deadline > unixMs(system_clock::now() + minutes(5))) {
        throw std::runtime_error("Expected a five-minute absolute deadline in the WAL");
    }

    // Simulate a restart with only one second left on the original TTL.
    const auto expires = system_clock::now() + seconds(1);
    record["expires_at_ms"] = unixMs(expires);
    std::ofstream("wal.log") << record << '\n';
    {
        Cache restored;
        Recover(restored);
        if (restored.get("live") != json(42)) {
            throw std::runtime_error("Lost an unexpired key during recovery");
        }
        std::this_thread::sleep_until(expires + milliseconds(20));
        if (restored.get("live")) {
            throw std::runtime_error("Recovery extended the original TTL");
        }
    }
    Cache restarted;
    Recover(restarted);
    if (restarted.get("live")) {
        throw std::runtime_error("Restored a key after its deadline");
    }
}

void checkExpiredOverwrite() {
    std::ofstream("wal.log")
        << "SET victim 1\n"
        << R"({"op":"SET","key":"old","value":2})" << '\n'
        << R"({"op":"SET","key":"old","value":3,"expires_at_ms":1})" << '\n'
        << R"({"op":"SET","key":"new","value":4,"evicted":"victim","expires_at_ms":1})" << '\n';
    Cache restored;
    Recover(restored);
    if (restored.get("victim") || restored.get("old") || restored.get("new")) {
        throw std::runtime_error("Expired writes must still supersede old and evicted keys");
    }
}

void checkTailRecovery() {
    for (const std::string tail : {R"({"op":"SET","key":"cut","value":)", "SET cut [1,", "SE",
                                   R"({"op":"SET","key":"complete","value":2})"}) {
        std::ofstream("wal.log", std::ios::binary) << "SET first 1\r\n" << tail;
        {
            Cache cache;
            Recover(cache);
            cache.set("after", 3, 0);
        }
        // A second restart catches a new record accidentally joined to the damaged tail.
        Cache restored;
        Recover(restored);
        if (restored.get("first") != json(1) || restored.get("cut") || restored.get("after") != json(3)) {
            throw std::runtime_error("Failed to append after repairing the WAL tail");
        }
        if (tail.back() == '}' && restored.get("complete") != json(2)) {
            throw std::runtime_error("Lost a complete record missing its final newline");
        }
    }
}

void checkCorruptRecords() {
    for (const std::string invalid : {
             "SET broken [", "DEL", "UNKNOWN key", "{bad json}", R"({"op":"UNKNOWN","key":"first"})",
             R"({"op":"SET","key":"bad","value":1,"expires_at_ms":18446744073709551615})",
             R"({"op":"SET","key":"bad","value":1,"lfu_at_ms":123})",
             R"({"op":"SET","key":"bad","value":1,"frequency":5,"lfu_at_ms":-1})",
             R"({"op":"SET","key":"bad","value":1,"frequency":5,"lfu_at_ms":18446744073709551615})",
             R"({"op":"SET","key":"bad","evicted":"first"})",
             R"({"op":"SET","key":"bad","value":1,"evicted":["first",2]})",
             R"({"op":"SET","key":"bad","value":1,"evicted":"first","expires_at_ms":"x"})"}) {
        const std::string contents = "SET first 1\n" + invalid + "\nSET later 3\n";
        std::ofstream("wal.log", std::ios::binary) << contents;
        Cache cache;
        bool reported = false;
        try {
            Recover(cache);
        } catch (const std::runtime_error& error) {
            reported = std::string(error.what()).find("line 2") != std::string::npos;
        }
        std::ifstream file("wal.log", std::ios::binary);
        const std::string actual(std::istreambuf_iterator<char>{file}, {});
        if (!reported || actual != contents || cache.get("first") != json(1) || cache.get("later")) {
            throw std::runtime_error("Expected recovery to stop safely at the corrupt record");
        }
    }
}

void checkSnapshotRecovery() {
    using namespace std::chrono;
    const auto deadline = duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count() + 60000;
    std::ofstream("wal.log") << "SET removed 0\n";
    {
        Cache cache(3);
        Recover(cache);
        cache.del("removed", 0);
        cache.set("hot", 1, 0, deadline);
        cache.get("hot");
        cache.set("older", 2, 0);
        cache.set("newer", 3, 0);
        cache.compact();
    }

    std::ifstream log("wal.log");
    std::string line;
    int records = 0;
    while (std::getline(log, line)) {
        const auto record = json::parse(line);
        if (record.at("key") == "hot" &&
            (record.at("frequency") != 2 || record.at("expires_at_ms") != deadline)) {
            throw std::runtime_error("Snapshot changed frequency or deadline");
        }
        ++records;
    }
    log.close();
    if (records != 3) throw std::runtime_error("Expected one record per live key");

    // Simulate interruption while writing the next snapshot.
    std::ofstream("wal.log.tmp") << R"({"op":"SET","key":"partial")";
    {
        Cache restored(3);
        Recover(restored);
        restored.set("next", 4, 0);
        if (restored.get("older") || restored.get("hot") != json(1) ||
            restored.get("newer") != json(3) || restored.get("next") != json(4)) {
            throw std::runtime_error("Snapshot lost global LFU order or recency");
        }
        restored.compact();
        restored.del("hot", 0);
        restored.set("next", 5, 0);
    }
    Cache again(3);
    Recover(again);
    if (again.get("hot") || again.get("next") != json(5) || again.metrics().size != 2) {
        throw std::runtime_error("Lost writes queued after a snapshot");
    }
}

void checkAgingWithoutCleaner() {
    using namespace std::chrono;
    std::ofstream("wal.log").close();
    // Keep the keys on different shards so the cold shard only ages at eviction.
    const std::string old = "old";
    std::string active = "new";
    while (std::hash<std::string>{}(old) % 16 == std::hash<std::string>{}(active) % 16) {
        active += "x";
    }
    Cache cache(2, 0, Cache::Locking::Sharded, {}, seconds(1));
    cache.set(old, 1, 1);
    for (int i = 0; i < 7; ++i) cache.get(old);
    cache.set(active, 2, 1);
    std::this_thread::sleep_for(milliseconds(1100));
    for (int i = 0; i < 4; ++i) cache.get(active);
    cache.set("incoming", 3, 0);
    const auto stats = cache.metrics();
    if (stats.lfuDecays != 1 || stats.evictions != 1 || stats.expirations != 0 ||
        cache.get(old) || cache.get(active) != json(2)) {
        throw std::runtime_error("Eviction used stale LFU counts across shards");
    }
}

void checkAgingRecovery() {
    using namespace std::chrono;
    const auto nowMs = duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
    const auto deadline = nowMs + 600000;
    // Exercise a missed interval, a very long gap, an overwrite and a legacy snapshot.
    {
        std::ofstream log("wal.log");
        log << json{{"op", "SET"}, {"key", "a"}, {"value", 0}} << '\n';
        log << json{{"op", "SET"}, {"key", "a"}, {"value", 1}, {"expires_at_ms", deadline},
                    {"frequency", 19}, {"lfu_at_ms", nowMs - 125000}} << '\n';
        log << json{{"op", "SET"}, {"key", "b"}, {"value", 2},
                    {"frequency", std::numeric_limits<std::uint64_t>::max()}, {"lfu_at_ms", 1}} << '\n';
        log << json{{"op", "SET"}, {"key", "c"}, {"value", 3}, {"frequency", 5}} << '\n';
    }
    {
        Cache cache(3);
        Recover(cache);
        cache.compact();
        cache.set("a", 4, 0, deadline);
    }
    {
        std::ifstream log("wal.log");
        json a, b, c, update;
        if (!(log >> a >> b >> c >> update) || a.at("frequency") != 4 ||
            a.at("expires_at_ms") != deadline || a.at("lfu_at_ms") <= 0 ||
            b.at("frequency") != 1 || c.at("frequency") != 5 ||
            update.at("frequency") != 5 || update.at("lfu_at_ms") <= 0) {
            throw std::runtime_error("Unexpected aged frequency or changed TTL in the WAL");
        }
    }
    Cache restored(3);
    Recover(restored);
    restored.set("next", 5, 0);
    if (restored.get("b") || restored.get("a") != json(4) || restored.get("c") != json(3)) {
        throw std::runtime_error("Recovered LFU order did not reflect elapsed time");
    }
}

void checkAutomaticCompaction() {
    std::ofstream("wal.log").close();
    {
        Cache cache;
        cache.set("large", std::string(1024 * 1024, 'x'), 0);
        cache.set("large", 7, 0);
        cache.ttlExpire();
    }
    if (fs::file_size("wal.log") > 1024) throw std::runtime_error("Expected automatic compaction");
    fs::create_directory("wal.log.tmp");
    {
        Cache cache;
        Recover(cache);
        cache.set("before", 8, 0);
        cache.compact(); // The directory blocks staging. The old WAL must remain writable.
        cache.set("after", 9, 0);
    }
    fs::remove("wal.log.tmp");
    Cache restored;
    Recover(restored);
    if (restored.get("large") != json(7) || restored.get("before") != json(8) ||
        restored.get("after") != json(9)) {
        throw std::runtime_error("Failed compaction lost earlier or later writes");
    }
}

void checkDeadlineHeap() {
    using namespace std::chrono;
    std::ofstream("wal.log").close();
    const auto early = system_clock::now() + seconds(1);
    const auto earlyMs = duration_cast<milliseconds>(early.time_since_epoch()).count();
    const auto lateMs = earlyMs + 60000;
    {
        Cache cache(96, 384);
        for (int i = 100; i < 196; ++i) {
            cache.set(std::to_string(i), 1, 0, i % 4 == 0 ? lateMs : earlyMs);
        }
        for (int i = 100; i < 196; ++i) {
            const auto key = std::to_string(i);
            if (i % 4 == 2) cache.del(key, 0);
            cache.set(key, 2, 0, i % 4 == 0 ? earlyMs : lateMs);
            if (i % 4 == 0) cache.get(key); // Expire hot keys before evicting live ones.
        }
        std::this_thread::sleep_until(early + milliseconds(20));
        cache.set("add", std::string(91, 'x'), 0);
        cache.ttlExpire();
        const auto stats = cache.metrics();
        if (stats.expirations != 24 || stats.evictions != 0 || stats.size != 73 || stats.usedBytes != 384) {
            throw std::runtime_error("Deadline refresh or expired byte reclamation failed");
        }
        cache.compact();
    }
    Cache restored(96, 384);
    Recover(restored);
    if (restored.metrics().usedBytes != 384) throw std::runtime_error("Incorrect snapshot byte count");
    for (int i = 100; i < 196; ++i) {
        const auto value = restored.get(std::to_string(i));
        if (value.has_value() != (i % 4 != 0)) throw std::runtime_error("Stale deadline after refresh");
    }
}

void checkSmallerBudgetOnRestart() {
    std::ofstream("wal.log").close();
    {
        Cache cache;
        cache.set("a", 1, 0);
        cache.set("b", 2, 0);
        cache.set("a", "oversized", 0);
    }
    Cache restored(100, 4);
    Recover(restored);
    const auto stats = restored.metrics();
    if (restored.get("a") || restored.get("b") != json(2) || stats.usedBytes != 2 || stats.evictions != 0) {
        throw std::runtime_error("A smaller byte limit restored an obsolete version of a key");
    }
}

void checkReservationRollback() {
    std::ofstream("wal.log").close();
    // A small overwrite with frequency and timestamp needs just over 100 bytes.
    Cache cache(2, 128, Cache::Locking::Sharded, {112, false});
    cache.set("a", 1, 0);
    // Both records fit in the cache, but exceed the WAL record limit. Exercise
    // rollback of a new slot as well as growth of an existing value.
    for (const auto key : {"b", "a"}) {
        try {
            cache.set(key, std::string(92, 'x'), 0);
            throw std::runtime_error("Oversized WAL record accepted");
        } catch (const WAL::RecordTooLarge&) {
        }
    }
    if (cache.get("b") || cache.get("a") != json(1)) {
        throw std::runtime_error("Rejected write changed the cache");
    }
    cache.set("b", 2, 0);
    cache.set("a", std::string(123, 'x'), 1); // Fill all 128 bytes via replay.
    auto stats = cache.metrics();
    if (stats.size != 2 || stats.usedBytes != 128 || stats.evictions) {
        throw std::runtime_error("WAL rejection leaked a capacity reservation");
    }
    cache.set("a", 1, 0); // Shrink, delete and then refill to both limits.
    cache.del("b", 0);
    cache.set("c", std::string(123, 'x'), 1);
    stats = cache.metrics();
    if (stats.size != 2 || stats.usedBytes != 128 || cache.get("a") != json(1)) {
        throw std::runtime_error("Shrink or delete failed to release capacity");
    }
}

void checkConcurrentInserts(bool byteLimited) {
    std::ofstream("wal.log").close();
    constexpr int workers = 8;
    constexpr int batch = workers * 64;
    constexpr int limit = batch + 1;
    // Each four-character key and one-digit value costs exactly five bytes.
    const auto capacity = byteLimited ? 2 * limit : limit;
    const auto budget = byteLimited ? 5 * limit : 0;
    {
        Cache cache(capacity, budget);
        cache.set("keep", 1, 0);
        cache.get("keep");
        for (int round = 0; round < 2; ++round) {
            std::promise<void> start;
            auto ready = start.get_future().share();
            std::vector<std::future<void>> jobs;
            for (int id = 0; id < workers; ++id) {
                jobs.push_back(std::async(std::launch::async, [&, ready, id, round] {
                    ready.get();
                    for (int i = id; i < batch; i += workers) {
                        cache.set(std::to_string(1000 + round * batch + i), 1, 0);
                    }
                }));
            }
            start.set_value();
            for (auto& job : jobs) job.get();
            const auto stats = cache.metrics();
            if (stats.size != limit || stats.usedBytes != 5 * limit ||
                stats.evictions != static_cast<std::uint64_t>(round * batch)) {
                throw std::runtime_error("Concurrent inserts violated a global capacity limit");
            }
        }
        if (!cache.get("keep")) throw std::runtime_error("Lost the hot key under pressure");
    }

    Cache restored(capacity, budget);
    Recover(restored);
    if (!restored.get("keep")) throw std::runtime_error("WAL lost the hot key");
    for (int i = 0; i < 2 * batch; ++i) {
        // All first-round keys are older than every second-round key at equal frequency.
        if (restored.get(std::to_string(1000 + i)).has_value() != (i >= batch)) {
            throw std::runtime_error("Recovered keys violated the global LFU tie-break");
        }
    }
}

void checkConcurrentSnapshots(bool sync) {
    std::ofstream("wal.log").close();
    constexpr int workers = 8;
    constexpr int capacity = 32;
    std::vector<std::optional<json>> expected;
    {
        // A tiny byte limit exercises backpressure while snapshots share the queue.
        Cache cache(capacity, 100, Cache::Locking::Sharded, {128, sync});
        std::vector<std::thread> writers;
        for (int worker = 0; worker < workers; ++worker) {
            writers.emplace_back([worker, &cache] {
                for (int i = 0; i < 300; ++i) {
                    const auto key = std::to_string((i * workers + worker) % 64);
                    cache.set(key, i, 0);
                    cache.get(key);
                    if (i % 7 == 0) cache.del(key, 0);
                    if (i % 100 == 50) cache.compact();
                }
            });
        }
        for (auto& writer : writers) writer.join();
        const auto wal = cache.walStats();
        if (!wal.peakBytes || wal.peakBytes > 128 || wal.failed) {
            throw std::runtime_error("WAL exceeded its pending byte budget or failed");
        }
        const auto stats = cache.metrics();
        if (stats.size > capacity || stats.usedBytes > 100 ||
            stats.hits + stats.misses != workers * 300 || !stats.evictions) {
            throw std::runtime_error("Invalid cross-shard capacity or counters");
        }
        for (int i = 0; i < 64; ++i) expected.push_back(cache.get(std::to_string(i)));
    }
    Cache restored(capacity, 100);
    Recover(restored);
    for (int i = 0; i < 64; ++i) {
        if (restored.get(std::to_string(i)) != expected[i]) {
            throw std::runtime_error("Concurrent snapshot diverged from live cache");
        }
    }
}

int main() {
    // Cache and Recover both use wal.log in the working directory.
    const auto original = fs::current_path();
    const auto id = std::chrono::steady_clock::now().time_since_epoch().count();
    const auto scratch = fs::temp_directory_path() / ("memkv-test-" + std::to_string(id));
    if (!fs::create_directory(scratch)) {
        return 1;
    }
    fs::current_path(scratch);
    int result = 0;
    try {
        checkEvictionRecovery();
        checkMixedLogRecovery();
        checkExpirationRecovery();
        checkExpiredOverwrite();
        checkTailRecovery();
        checkCorruptRecords();
        checkSnapshotRecovery();
        checkAgingWithoutCleaner();
        checkAgingRecovery();
        checkAutomaticCompaction();
        checkDeadlineHeap();
        checkSmallerBudgetOnRestart();
        checkReservationRollback();
        checkConcurrentInserts(false);
        checkConcurrentInserts(true);
        checkConcurrentSnapshots(false);
        checkConcurrentSnapshots(true);
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        result = 1;
    }
    fs::current_path(original);
    fs::remove(scratch / "wal.log.tmp");
    fs::remove(scratch / "wal.log");
    fs::remove(scratch);
    return result;
}
