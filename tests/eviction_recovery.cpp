#include "recover.h"

#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>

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
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        result = 1;
    }
    fs::current_path(original);
    fs::remove(scratch / "wal.log");
    fs::remove(scratch);
    return result;
}
