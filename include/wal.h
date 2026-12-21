#pragma once

#include "json.hpp"

#include <condition_variable>
#include <cstdint>
#include <fstream>
#include <mutex>
#include <optional>
#include <queue>
#include <string>
#include <thread>
#include <variant>
#include <vector>

class WAL {
public:
    struct SnapshotEntry {
        std::string key;
        nlohmann::json value;
        std::int64_t deadlineMs;
        std::uint64_t frequency;
        std::uint64_t lastAccess;
    };
    using Snapshot = std::vector<SnapshotEntry>;

    explicit WAL(const std::string& filename);
    ~WAL();

    void logSet(const std::string& key, const nlohmann::json& value,
                const std::optional<std::string>& evicted, std::int64_t expiresAtMs);
    void logDel(const std::string& key);
    bool needsCompaction();
    void compact(Snapshot snapshot);

private:
    using Job = std::variant<std::string, Snapshot>;
    static constexpr std::uintmax_t compactAfter = 1024 * 1024;

    void enqueue(Job job);
    void worker();
    void replaceLog(Snapshot& snapshot);

    const std::string filename;
    std::ofstream out;
    std::queue<Job> queue;
    std::mutex mtx;
    std::condition_variable cv;
    std::thread worker_thread;
    std::uintmax_t growth = 0;
    bool failed = false;
    bool stop = false;
};
