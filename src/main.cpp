#include <iostream>
#include <charconv>
#include <cstdlib>
#include <stdexcept>
#include <string>
#include <string_view>
#include "cache.h"
#include "server.h"
#include "ttl.h"
#include "recover.h"

namespace {
std::size_t readLimit(const char* name, std::size_t fallback, bool allowZero) {
    const char* configured = std::getenv(name);
    if (!configured) return fallback;
    const std::string_view text(configured);
    const auto end = text.data() + text.size();
    std::size_t limit = 0;
    const auto parsed = std::from_chars(text.data(), end, limit);
    if (parsed.ec != std::errc{} || parsed.ptr != end || (!allowZero && limit == 0)) {
        const auto requirement = allowZero ? "a nonnegative integer" : "a positive integer";
        throw std::invalid_argument(std::string(name) + " must be " + requirement);
    }
    return limit;
}
}

int main() try {
    const auto capacity = readLimit("MEMKV_CAPACITY", Cache::defaultCapacity, false);
    const auto maxBytes = readLimit("MEMKV_MAX_BYTES", 0, true);
    WalOptions options;
    options.queueBytes = readLimit("MEMKV_WAL_QUEUE_BYTES", options.queueBytes, false);
    if (const char* setting = std::getenv("MEMKV_WAL_SYNC")) {
        const std::string_view mode(setting);
        if (mode != "always" && mode != "async") {
            throw std::invalid_argument("MEMKV_WAL_SYNC must be async or always");
        }
        options.sync = mode == "always";
    }
    Cache cache(capacity, maxBytes, Cache::Locking::Sharded, options);
    Recover(cache);
    TTLCleaner cleaner(cache);
    start_server(cache);
    return 0;
} catch (const std::exception& error) {
    std::cerr << "MemKV startup failed: " << error.what() << '\n';
    return 1;
}
