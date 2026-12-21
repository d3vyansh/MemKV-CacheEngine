#pragma once

#include "wal.h"

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <limits>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>

using json = nlohmann::json;

struct CacheMetrics {
    std::uint64_t hits = 0;
    std::uint64_t misses = 0;
    std::uint64_t evictions = 0;
    std::uint64_t expirations = 0;
    std::size_t size = 0;
    std::size_t capacity = 0;

    double hitRatio() const {
        const auto reads = hits + misses;
        return reads == 0 ? 0.0 : static_cast<double>(hits) / reads;
    }
};

class Cache {
public:
    Cache(std::size_t capacity = 100) : capacity(capacity), wal("wal.log") {}

    static constexpr std::chrono::seconds defaultTTL{300};
    static constexpr std::chrono::seconds maxTTL{std::numeric_limits<std::int32_t>::max()};

    void set(const std::string& key, const json& value, std::int8_t mode,
             std::optional<std::int64_t> expiresAtMs = std::nullopt,
             std::chrono::seconds ttl = defaultTTL, std::uint64_t initialFrequency = 1);
    std::optional<json> get(const std::string& key);
    bool del(const std::string& key, std::int8_t mode);
    void ttlExpire();
    CacheMetrics metrics();
    void LFUevict();
    void compact();

private:
    using Clock = std::chrono::steady_clock;
    using Rank = std::pair<std::uint64_t, std::uint64_t>; // Frequency, then access order.

    struct Entry {
        json value;
        Clock::time_point expires;
        std::int64_t deadlineMs;
        Rank rank;
    };

    enum class Removal { Delete, Eviction, Expiration, Replay };

    struct Shard {
        std::mutex mutex;
        std::unordered_map<std::string, Entry> entries;
        std::map<Rank, std::string> ranking;
        CacheMetrics counters;

        using Iterator = decltype(entries)::iterator;
        void erase(Iterator it, Removal reason);
        void expire(Clock::time_point now);
    };

    static constexpr std::size_t shardCount = 16;
    using AllLocks = std::array<std::unique_lock<std::mutex>, shardCount>;

    std::array<Shard, shardCount> shards;
    std::atomic<std::uint64_t> accessOrder{0};
    const std::size_t capacity;
    WAL wal;

    Shard& shardFor(const std::string& key);
    AllLocks lockAll();
    void touch(Shard& shard, Entry& entry);
    std::size_t sizeUnlocked() const;
    Shard* victimShard();
};
