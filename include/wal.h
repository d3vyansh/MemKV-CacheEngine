#pragma once

#include <string>
#include <queue>
#include <mutex>
#include <condition_variable>
#include <thread>
#include <fstream>
#include <optional>
#include <cstdint>
#include "json.hpp"

class WAL {
public:
    // constructor
    explicit WAL(const std::string& filename);

    // destructor (important for flushing)
    ~WAL();

    // log operations
    void logSet(const std::string& key, const nlohmann::json& value,
                const std::optional<std::string>& evicted, std::int64_t expiresAtMs);
    void logDel(const std::string& key);

private:
    void enqueue(std::string entry);
    void worker();  // background thread

    std::ofstream out;

    std::queue<std::string> queue;
    std::mutex mtx;
    std::condition_variable cv;

    std::thread worker_thread;
    bool stop = false;

    
};
