#pragma once    

#include "cache.h"

#include <future>
#include <thread>

class TTLCleaner {
public:
    explicit TTLCleaner(Cache& cache);
    ~TTLCleaner();

private:
    std::promise<void> stop;
    std::thread worker;
};
