#pragma once

#include "json.hpp"

#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <mutex>
#include <queue>
#include <stdexcept>
#include <string>
#include <thread>
#include <variant>
#include <vector>

struct WalOptions {
    std::size_t queueBytes = 8 * 1024 * 1024;
    bool sync = false;
};

struct WalStats {
    std::size_t pendingBytes = 0;
    std::size_t peakBytes = 0;
    std::uint64_t waits = 0;
    bool failed = false;
};

class WAL {
public:
    struct RecordTooLarge : std::runtime_error {
        RecordTooLarge() : std::runtime_error("Record exceeds MEMKV_WAL_QUEUE_BYTES") {}
    };
    struct SnapshotEntry {
        std::string key;
        nlohmann::json value;
        std::int64_t deadlineMs;
        std::uint64_t frequency;
        std::uint64_t lastAccess;
        std::int64_t frequencyAtMs;
    };
    using Snapshot = std::vector<SnapshotEntry>;

    explicit WAL(const std::string& filename, WalOptions options = {});
    ~WAL();

    void logSet(const std::string& key, const nlohmann::json& value,
                const std::vector<std::string>& evicted, std::int64_t expiresAtMs,
                std::uint64_t frequency, std::int64_t frequencyAtMs);
    void logDel(const std::string& key);
    bool needsCompaction();
    WalStats stats();
    void compact(Snapshot snapshot);

private:
    using Job = std::variant<std::string, Snapshot>;
    static constexpr std::uintmax_t compactAfter = 1024 * 1024;

    void enqueue(std::string record);
    void worker();
    void replaceLog(Snapshot& snapshot);

    const std::string filename;
    const WalOptions options;
    using File = std::unique_ptr<std::FILE, int (*)(std::FILE*)>;
    File out;
    std::queue<Job> queue;
    std::mutex mtx;
    std::condition_variable cv;
    std::condition_variable progress;
    std::thread worker_thread;
    std::uintmax_t growth = 0;
    WalStats counters;
    std::uint64_t submitted = 0;
    std::uint64_t completed = 0;
    bool snapshotPending = false;
    bool stop = false;
};
