#include "recover.h"

#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <iterator>
#include <stdexcept>
#include <thread>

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
             R"({"op":"SET","key":"bad","evicted":"first"})",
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
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        result = 1;
    }
    fs::current_path(original);
    fs::remove(scratch / "wal.log");
    fs::remove(scratch);
    return result;
}
