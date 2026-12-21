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

void Cache::Shard::fixDeadline(std::size_t index) {
    // A refreshed or moved deadline can travel in either direction.
    auto* node = deadlines[index];
    while (index > 0) {
        const auto parent = (index - 1) / 2;
        if (deadlines[parent]->second.expires <= node->second.expires) break;
        deadlines[index] = deadlines[parent];
        deadlines[index]->second.heapIndex = index;
        index = parent;
    }
    while (2 * index + 1 < deadlines.size()) {
        auto child = 2 * index + 1;
        if (child + 1 < deadlines.size() &&
            deadlines[child + 1]->second.expires < deadlines[child]->second.expires) {
            ++child;
        }
        if (node->second.expires <= deadlines[child]->second.expires) break;
        deadlines[index] = deadlines[child];
        deadlines[index]->second.heapIndex = index;
        index = child;
    }
    deadlines[index] = node;
    node->second.heapIndex = index;
}

void Cache::Shard::erase(Iterator it, Removal reason) {
    if (reason == Removal::Expiration) ++counters.expirations;
    if (reason == Removal::Eviction) ++counters.evictions;
    const auto index = it->second.heapIndex;
    deadlines[index] = deadlines.back();
    deadlines.pop_back();
    if (index < deadlines.size()) fixDeadline(index);
    counters.usedBytes -= it->second.bytes;
    ranking.erase(it->second.rank);
    entries.erase(it);
}

void Cache::Shard::expire(Clock::time_point now, Removal reason) {
    while (!deadlines.empty() && deadlines.front()->second.expires <= now) {
        erase(entries.find(deadlines.front()->first), reason);
    }
}

std::vector<std::string> Cache::selectVictims(const std::string& key, std::size_t bytes,
                                               std::size_t previousBytes) const {
    bool needsSlot = previousBytes == 0 && sizeUnlocked() >= capacity;
    std::size_t bytesToFree = 0;
    if (maxBytes != 0) {
        std::size_t used = 0;
        for (const auto& shard : shards) used += shard.counters.usedBytes;
        const auto otherBytes = used - previousBytes;
        if (otherBytes > maxBytes - bytes) bytesToFree = otherBytes - (maxBytes - bytes);
    }
    if (!needsSlot && bytesToFree == 0) return {};

    // Merge the ordered shard indexes without removing anything until WAL enqueue succeeds.
    std::array<std::map<Rank, std::string>::const_iterator, shardCount> next;
    for (std::size_t i = 0; i < shardCount; ++i) next[i] = shards[i].ranking.begin();
    std::vector<std::string> victims;
    while (needsSlot || bytesToFree > 0) {
        std::size_t best = shardCount;
        for (std::size_t i = 0; i < shardCount; ++i) {
            const auto end = shards[i].ranking.end();
            if (next[i] != end && next[i]->second == key) ++next[i];
            if (next[i] == end) continue;
            if (best == shardCount || next[i]->first < next[best]->first) best = i;
        }
        if (best == shardCount) throw std::logic_error("Inconsistent cache capacity");
        const auto& victim = next[best]->second;
        ++next[best];
        victims.push_back(victim);
        bytesToFree -= std::min(bytesToFree, shards[best].entries.at(victim).bytes);
        needsSlot = false;
    }
    return victims;
}

bool Cache::set(const std::string& key, const json& value, std::int8_t mode,
                std::optional<std::int64_t> expiresAtMs, std::chrono::seconds ttl,
                std::uint64_t initialFrequency) {
    using namespace std::chrono;
    if (ttl <= seconds::zero() || ttl > maxTTL) {
        throw std::invalid_argument("TTL is out of range");
    }
    if (capacity == 0) return false;

    const bool replay = mode != 0;
    const auto bytes = key.size() + value.dump().size();
    if (maxBytes && bytes > maxBytes) {
        // Under a smaller restart budget, an oversized record still replaces its old value.
        if (replay) del(key, mode);
        return false;
    }

    auto& shard = shardFor(key);
    std::unique_lock<std::mutex> local(shard.mutex);
    AllLocks all;
    auto existing = shard.entries.find(key);
    const bool global = existing == shard.entries.end() || (maxBytes && bytes > existing->second.bytes);
    if (global) {
        local.unlock();
        all = lockAll();
    }

    const auto now = Clock::now();
    const auto expiryReason = replay ? Removal::Replay : Removal::Expiration;
    if (global) {
        // Expired keys must release their space before any live LFU victim is chosen.
        for (auto& part : shards) part.expire(now, expiryReason);
    } else {
        shard.expire(now, expiryReason);
    }
    existing = shard.entries.find(key);
    const auto nowMs = duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
    const auto deadlineMs = expiresAtMs.value_or(nowMs + duration_cast<milliseconds>(ttl).count());
    if (deadlineMs <= nowMs) {
        if (existing != shard.entries.end()) shard.erase(existing, Removal::Replay);
        return false;
    }
    const auto remaining = std::min(duration_cast<milliseconds>(maxTTL), milliseconds(deadlineMs - nowMs));
    const auto previousBytes = existing == shard.entries.end() ? 0 : existing->second.bytes;
    std::vector<std::string> victims;
    if (global) victims = selectVictims(key, bytes, previousBytes);
    if (!replay) wal.logSet(key, value, victims, deadlineMs);
    for (const auto& victim : victims) {
        auto& part = shardFor(victim);
        part.erase(part.entries.find(victim), replay ? Removal::Replay : Removal::Eviction);
    }

    if (existing != shard.entries.end()) {
        auto& entry = existing->second;
        entry.value = value;
        entry.expires = now + remaining;
        entry.deadlineMs = deadlineMs;
        entry.bytes = bytes;
        shard.fixDeadline(entry.heapIndex);
        touch(shard, entry);
    } else {
        Rank rank{initialFrequency, accessOrder.fetch_add(1, std::memory_order_relaxed)};
        Entry entry{value, now + remaining, deadlineMs, rank, bytes, shard.deadlines.size()};
        auto inserted = shard.entries.emplace(key, std::move(entry)).first;
        shard.ranking.emplace(rank, key);
        shard.deadlines.push_back(&*inserted);
        shard.fixDeadline(inserted->second.heapIndex);
    }
    shard.counters.usedBytes = shard.counters.usedBytes - previousBytes + bytes;
    return true;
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
    result.maxBytes = maxBytes;
    for (auto& shard : shards) {
        shard.expire(now);
        result.size += shard.entries.size();
        result.usedBytes += shard.counters.usedBytes;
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
