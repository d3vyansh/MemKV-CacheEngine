#include <iostream>
#include "cache.h"
#include "server.h"
#include "ttl.h"
#include "recover.h"

int main() try {
    Cache cache;
    Recover(cache);
    TTLCleaner cleaner(cache);
    start_server(cache);
    return 0;
} catch (const std::exception& error) {
    std::cerr << "MemKV startup failed: " << error.what() << '\n';
    return 1;
}
