#include <iostream>
#include <charconv>
#include <cstdlib>
#include <stdexcept>
#include <string_view>
#include "cache.h"
#include "server.h"
#include "ttl.h"
#include "recover.h"

namespace {
std::size_t byteLimit() {
    const char* configured = std::getenv("MEMKV_MAX_BYTES");
    if (!configured) return 0;
    const std::string_view text(configured);
    const auto end = text.data() + text.size();
    std::size_t limit = 0;
    const auto parsed = std::from_chars(text.data(), end, limit);
    if (parsed.ec != std::errc{} || parsed.ptr != end) {
        throw std::invalid_argument("MEMKV_MAX_BYTES must be a nonnegative integer");
    }
    return limit;
}
}

int main() try {
    Cache cache(100, byteLimit());
    Recover(cache);
    TTLCleaner cleaner(cache);
    start_server(cache);
    return 0;
} catch (const std::exception& error) {
    std::cerr << "MemKV startup failed: " << error.what() << '\n';
    return 1;
}
