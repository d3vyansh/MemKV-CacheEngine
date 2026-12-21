#include "wal.h"

#include <algorithm>
#include <filesystem>
#include <iostream>
#include <stdexcept>
#include <utility>

using json = nlohmann::json;

WAL::WAL(const std::string& filename)
    : filename(filename), out(filename, std::ios::app | std::ios::binary) {
    if (!out) throw std::runtime_error("Cannot open " + filename + " for append");
    growth = std::filesystem::file_size(filename);
    worker_thread = std::thread(&WAL::worker, this);
}

WAL::~WAL() {
    {
        std::lock_guard<std::mutex> lock(mtx);
        stop = true;
    }
    cv.notify_one();
    worker_thread.join();
}

void WAL::logSet(const std::string& key, const json& value,
                 const std::vector<std::string>& evicted, std::int64_t expiresAtMs) {
    json record = {{"op", "SET"}, {"key", key}, {"value", value}, {"expires_at_ms", expiresAtMs}};
    if (evicted.size() == 1) record["evicted"] = evicted.front();
    if (evicted.size() > 1) record["evicted"] = evicted;
    enqueue(record.dump());
}

void WAL::logDel(const std::string& key) {
    enqueue(json({{"op", "DEL"}, {"key", key}}).dump());
}

bool WAL::needsCompaction() {
    std::lock_guard<std::mutex> lock(mtx);
    return !failed && growth >= compactAfter;
}

void WAL::compact(Snapshot snapshot) {
    enqueue(std::move(snapshot));
}

void WAL::enqueue(Job job) {
    {
        std::lock_guard<std::mutex> lock(mtx);
        if (failed) throw std::runtime_error("WAL writer failed");
        queue.push(std::move(job));
        if (auto* line = std::get_if<std::string>(&queue.back())) {
            growth += line->size() + 1;
        } else {
            growth = 0;
        }
    }
    cv.notify_one();
}

void WAL::replaceLog(Snapshot& snapshot) {
    // Replay oldest first so equal-frequency keys keep their tie-breaking order.
    std::sort(snapshot.begin(), snapshot.end(), [](const auto& a, const auto& b) {
        return a.lastAccess < b.lastAccess;
    });
    const auto temporary = filename + ".tmp";
    std::ofstream next(temporary, std::ios::trunc | std::ios::binary);
    for (const auto& entry : snapshot) {
        if (!next) break;
        json record = {{"op", "SET"}, {"key", entry.key}, {"value", entry.value},
                       {"expires_at_ms", entry.deadlineMs}, {"frequency", entry.frequency}};
        next << record.dump() << '\n';
    }
    next.close();
    if (!next) throw std::runtime_error("Cannot write " + temporary);

    // Both files live in the same directory. Never unlink the original first.
    out.close();
    if (!out) throw std::runtime_error("Cannot close " + filename);
    std::error_code error;
    std::filesystem::rename(temporary, filename, error);
    out.open(filename, std::ios::app | std::ios::binary);
    if (error) throw std::system_error(error, "Cannot install WAL snapshot");
}

void WAL::worker() {
    std::queue<Job> batch;
    while (true) {
        {
            std::unique_lock<std::mutex> lock(mtx);
            cv.wait(lock, [&] { return !queue.empty() || stop; });
            if (queue.empty()) return;
            batch.swap(queue);
        }

        while (!batch.empty() && out) {
            auto& job = batch.front();
            if (auto* line = std::get_if<std::string>(&job)) {
                out << *line << '\n';
            } else if (out.flush()) {
                try {
                    replaceLog(std::get<Snapshot>(job));
                } catch (const std::exception& error) {
                    std::cerr << "WAL compaction failed: " << error.what() << '\n';
                    std::lock_guard<std::mutex> lock(mtx);
                    growth = compactAfter;
                }
            }
            batch.pop();
        }
        if (!out.flush()) {
            std::lock_guard<std::mutex> lock(mtx);
            failed = true;
            std::cerr << "WAL write failed. Rejecting subsequent writes.\n";
            return;
        }
    }
}

