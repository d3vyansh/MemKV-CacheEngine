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
#include <vector>

using json = nlohmann::json;

struct CacheMetrics {
    std::uint64_t hits = 0;
    std::uint64_t misses = 0;
    std::uint64_t evictions = 0;
    std::uint64_t expirations = 0;
    std::uint64_t lfuDecays = 0;
    std::int64_t lfuDecaySeconds = 0;
    std::size_t size = 0;
    std::size_t capacity = 0;
    std::size_t usedBytes = 0;
    std::size_t maxBytes = 0;

    double hitRatio() const {
        const auto reads = hits + misses;
        return reads == 0 ? 0.0 : static_cast<double>(hits) / reads;
    }
};

class Cache {
public:
    static constexpr std::size_t defaultCapacity = 100;
    static constexpr std::chrono::seconds defaultLFUDecay{60};
    enum class Locking { Single, Sharded };
    Cache(std::size_t capacity = defaultCapacity, std::size_t maxBytes = 0,
          Locking locking = Locking::Sharded, WalOptions options = {},
          std::chrono::seconds lfuDecay = defaultLFUDecay);

    static constexpr std::chrono::seconds defaultTTL{300};
    static constexpr std::chrono::seconds maxTTL{std::numeric_limits<std::int32_t>::max()};

    bool set(const std::string& key, const json& value, std::int8_t mode,
             std::optional<std::int64_t> expiresAtMs = std::nullopt,
             std::chrono::seconds ttl = defaultTTL, std::optional<std::uint64_t> savedFrequency = {},
             std::int64_t frequencyAtMs = 0);
    std::optional<json> get(const std::string& key);
    bool del(const std::string& key, std::int8_t mode);
    void ttlExpire();
    CacheMetrics metrics();
    WalStats walStats() { return wal.stats(); }
    void compact();

private:
    using Clock = std::chrono::steady_clock;
    using Rank = std::pair<std::uint64_t, std::uint64_t>; // Frequency, then access order.

    struct Entry {
        json value;
        Clock::time_point expires;
        std::int64_t deadlineMs;
        Rank rank;
        std::size_t bytes;
        std::size_t heapIndex;
    };

    enum class Removal { Delete, Eviction, Expiration, Replay };

    struct Shard {
        std::mutex mutex;
        using Entries = std::unordered_map<std::string, Entry>;
        Entries entries;
        // Node addresses survive unordered_map rehashes. Unlink before erasing.
        std::vector<Entries::value_type*> deadlines;
        std::map<Rank, std::string> ranking;
        Clock::time_point lastDecay;
        CacheMetrics counters;

        using Iterator = Entries::iterator;
        void fixDeadline(std::size_t index);
    };

    // The owning shard remains locked until the reservation commits or rolls back.
    struct Reservation {
        explicit Reservation(Cache& owner) : cache(owner) {}
        Reservation(const Reservation&) = delete;
        Reservation& operator=(const Reservation&) = delete;

        bool acquire(std::size_t previousBytes, std::size_t bytes);
        void commit();
        ~Reservation();

    private:
        Cache& cache;
        bool slot = false;
        std::size_t growth = 0;
    };

    static constexpr std::size_t shardCount = 16;
    using AllLocks = std::array<std::unique_lock<std::mutex>, shardCount>;

    std::array<Shard, shardCount> shards;
    const Locking locking;
    const std::chrono::seconds decayInterval;
    std::atomic<std::uint64_t> accessOrder{0};
    const std::size_t capacity;
    const std::size_t maxBytes;
    std::atomic<std::size_t> freeSlots;
    std::atomic<std::size_t> freeBytes;
    WAL wal;

    Shard& shardFor(const std::string& key);
    std::mutex& mutexFor(Shard& shard);
    AllLocks lockAll();
    void age(Shard& shard, Clock::time_point now);
    void touch(Shard& shard, Entry& entry, std::uint64_t frequency);
    void erase(Shard& shard, Shard::Iterator it, Removal reason);
    void expire(Shard& shard, Clock::time_point now, Removal reason = Removal::Expiration);
    std::vector<std::string> selectVictims(const std::string& key, std::size_t bytes,
                                           std::size_t previousBytes) const;
};
