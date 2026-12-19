#include "wal.h"
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <utility>

WAL::WAL(const std::string& filename)
    : out(filename, std::ios::app)
{
    if (!out) throw std::runtime_error("Cannot open " + filename + " for append");
    worker_thread = std::thread(&WAL::worker, this);
}

WAL::~WAL() {
    {
        std::lock_guard<std::mutex> lock(mtx);
        stop = true;
    }
    cv.notify_all();

    if (worker_thread.joinable()) {
        worker_thread.join();
    }
}

void WAL::logSet(const std::string& key, const nlohmann::json& value,
                 const std::optional<std::string>& evicted, std::int64_t expiresAtMs) {
    // Reads affect LFU order but are not logged. Persist the decision with the write.
    nlohmann::json record = {{"op", "SET"}, {"key", key}, {"value", value},
                             {"expires_at_ms", expiresAtMs}};
    if (evicted) {
        record["evicted"] = *evicted;
    }
    enqueue(record.dump());
}

void WAL::logDel(const std::string& key) {
    enqueue(nlohmann::json({{"op", "DEL"}, {"key", key}}).dump());
}

void WAL::enqueue(std::string entry) {
    {
        std::lock_guard<std::mutex> lock(mtx);
        if (!out) throw std::runtime_error("WAL writer failed");
        queue.push(std::move(entry));
    }

    cv.notify_one();
}

void WAL::worker() {
    while (true) {
        std::unique_lock<std::mutex> lock(mtx);

        cv.wait(lock, [&]() {
            return !queue.empty() || stop;
        });

        // drain queue
        while (!queue.empty()) {
            out << queue.front() << "\n";
            queue.pop();
        }

        if (!out.flush()) {
            std::cerr << "WAL write failed. Rejecting subsequent writes.\n";
            return;
        }

        if (stop) break;
    }
}

