#include "cache.h"

#include <algorithm>
#include <functional>
#include <iostream>
#include <stdexcept>
#include <utility>

Cache::Shard& Cache::shardFor(const std::string& key) {
    return shards[std::hash<std::string>{}(key) % shardCount];
}

Cache::AllLocks Cache::lockAll() {
    AllLocks locks;
    for (std::size_t i = 0; i < shards.size(); ++i) {
        locks[i] = std::unique_lock<std::mutex>(shards[i].mutex);
    }
    return locks;
}

std::size_t Cache::sizeUnlocked() const {
    std::size_t total = 0;
    for (const auto& shard : shards) total += shard.entries.size();
    return total;
}

Cache::Shard* Cache::victimShard() {
    Shard* victim = nullptr;
    for (auto& shard : shards) {
        if (shard.ranking.empty()) continue;
        if (!victim || shard.ranking.begin()->first < victim->ranking.begin()->first) {
            victim = &shard;
        }
    }
    return victim;
}

void Cache::touch(Shard& shard, Entry& entry) {
    auto node = shard.ranking.extract(entry.rank);
    if (entry.rank.first < std::numeric_limits<std::uint64_t>::max()) ++entry.rank.first;
    entry.rank.second = accessOrder.fetch_add(1, std::memory_order_relaxed);
    node.key() = entry.rank;
    shard.ranking.insert(std::move(node));
}

void Cache::Shard::erase(Iterator it, Removal reason) {
    if (reason == Removal::Expiration) ++counters.expirations;
    if (reason == Removal::Eviction) ++counters.evictions;
    ranking.erase(it->second.rank);
    entries.erase(it);
}

void Cache::Shard::expire(Clock::time_point now) {
    for (auto it = entries.begin(); it != entries.end();) {
        const auto current = it++;
        if (current->second.expires <= now) erase(current, Removal::Expiration);
    }
}

void Cache::set(const std::string& key, const json& value, std::int8_t mode,
                std::optional<std::int64_t> expiresAtMs, std::chrono::seconds ttl,
                std::uint64_t initialFrequency) {
    using namespace std::chrono;
    if (ttl <= seconds::zero() || ttl > maxTTL) {
        throw std::invalid_argument("TTL is out of range");
    }
    if (capacity == 0) return;

    auto& shard = shardFor(key);
    std::unique_lock<std::mutex> local(shard.mutex);
    AllLocks all;
    if (shard.entries.find(key) == shard.entries.end()) {
        // Admission must see global capacity. Drop the local lock before taking
        // all shards in index order, then recheck in case another writer won.
        local.unlock();
        all = lockAll();
    }
    auto existing = shard.entries.find(key);
    const bool replay = mode != 0;
    const auto now = Clock::now();
    const auto nowMs = duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
    const auto deadlineMs = expiresAtMs.value_or(nowMs + duration_cast<milliseconds>(ttl).count());
    if (deadlineMs <= nowMs) {
        if (existing != shard.entries.end()) shard.erase(existing, Removal::Replay);
        return;
    }
    const auto remaining = std::min(duration_cast<milliseconds>(maxTTL), milliseconds(deadlineMs - nowMs));
    if (existing != shard.entries.end()) {
        if (!replay) wal.logSet(key, value, std::nullopt, deadlineMs);
        auto& entry = existing->second;
        if (entry.expires <= now) {
            if (!replay) ++shard.counters.expirations;
            shard.ranking.erase(entry.rank);
            entry.rank = {initialFrequency, accessOrder.fetch_add(1, std::memory_order_relaxed)};
            shard.ranking.emplace(entry.rank, key);
        } else {
            touch(shard, entry);
        }
        entry.value = value;
        entry.expires = now + remaining;
        entry.deadlineMs = deadlineMs;
        return;
    }

    Shard* victim = nullptr;
    std::optional<std::string> evicted;
    if (sizeUnlocked() >= capacity) {
        victim = victimShard();
        evicted = victim->ranking.begin()->second;
    }
    if (!replay) wal.logSet(key, value, evicted, deadlineMs);
    if (victim) {
        auto it = victim->entries.find(*evicted);
        const auto reason = it->second.expires <= now ? Removal::Expiration : Removal::Eviction;
        victim->erase(it, replay ? Removal::Replay : reason);
    }

    Rank rank{initialFrequency, accessOrder.fetch_add(1, std::memory_order_relaxed)};
    shard.entries.emplace(key, Entry{value, now + remaining, deadlineMs, rank});
    shard.ranking.emplace(rank, key);
}

std::optional<json> Cache::get(const std::string& key) {
    auto& shard = shardFor(key);
    std::lock_guard<std::mutex> lock(shard.mutex);
    auto it = shard.entries.find(key);
    if (it == shard.entries.end() || it->second.expires <= Clock::now()) {
        if (it != shard.entries.end()) shard.erase(it, Removal::Expiration);
        ++shard.counters.misses;
        return std::nullopt;
    }
    touch(shard, it->second);
    ++shard.counters.hits;
    return it->second.value;
}

bool Cache::del(const std::string& key, std::int8_t mode) {
    auto& shard = shardFor(key);
    std::lock_guard<std::mutex> lock(shard.mutex);
    auto it = shard.entries.find(key);
    if (it == shard.entries.end()) return false;
    const bool live = it->second.expires > Clock::now();
    if (mode == 0 && live) wal.logDel(key);
    const auto reason = live ? Removal::Delete : Removal::Expiration;
    shard.erase(it, mode == 0 ? reason : Removal::Replay);
    return live;
}

void Cache::ttlExpire() {
    for (auto& shard : shards) {
        std::lock_guard<std::mutex> lock(shard.mutex);
        shard.expire(Clock::now());
    }
    if (wal.needsCompaction()) {
        try {
            compact();
        } catch (const std::exception& error) {
            std::cerr << "Cannot queue WAL snapshot: " << error.what() << '\n';
        }
    }
}

CacheMetrics Cache::metrics() {
    auto locks = lockAll();
    const auto now = Clock::now();
    CacheMetrics result;
    result.capacity = capacity;
    for (auto& shard : shards) {
        shard.expire(now);
        result.size += shard.entries.size();
        result.hits += shard.counters.hits;
        result.misses += shard.counters.misses;
        result.evictions += shard.counters.evictions;
        result.expirations += shard.counters.expirations;
    }
    return result;
}

void Cache::LFUevict() {
    auto locks = lockAll();
    if (auto* victim = victimShard()) {
        const auto& key = victim->ranking.begin()->second;
        auto it = victim->entries.find(key);
        wal.logDel(key);
        victim->erase(it, it->second.expires <= Clock::now() ? Removal::Expiration : Removal::Eviction);
    }
}

void Cache::compact() {
    auto locks = lockAll();
    const auto now = Clock::now();
    WAL::Snapshot snapshot;
    snapshot.reserve(sizeUnlocked());
    for (auto& shard : shards) {
        shard.expire(now);
        for (const auto& [key, entry] : shard.entries) {
            snapshot.push_back({key, entry.value, entry.deadlineMs, entry.rank.first, entry.rank.second});
        }
    }
    // Queue the cut while all mutations are excluded. The WAL thread performs
    // the file I/O, followed by any writes admitted after these locks release.
    wal.compact(std::move(snapshot));
}
