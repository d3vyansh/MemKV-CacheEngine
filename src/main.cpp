#include<iostream>
#include<chrono>
#include "cache.h"
#include "server.h"
#include "ttl.h"
#include "recover.h"
#include <thread>

int main() try {
    Cache cache; 
    Recover(cache) ; 
    std::thread ttl_thread(start_ttl_cleaner, std::ref(cache));
    start_server(cache);
    ttl_thread.join();
    return 0;
} catch (const std::exception& error) {
    std::cerr << "MemKV startup failed: " << error.what() << '\n';
    return 1;
}
