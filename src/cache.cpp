#include "cache.h"

#include <algorithm>
#include <functional>
#include <iostream>
#include <stdexcept>
#include <utility>

namespace {
using namespace std::chrono;

std::uint64_t increment(std::uint64_t count) {
    return count == std::numeric_limits<std::uint64_t>::max() ? count : count + 1;
}

std::uint64_t decayed(std::uint64_t count, std::int64_t periods) {
    if (periods >= 64) return 1;
    return std::max<std::uint64_t>(1, count >> periods);
}

std::int64_t unixMillis() {
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

// Keep steady-clock intervals in memory and store the equivalent wall-clock
// boundary in the log so recovery can account for time spent offline.
std::int64_t boundaryMillis(std::int64_t nowMs, steady_clock::duration sinceDecay) {
    return nowMs - duration_cast<milliseconds>(sinceDecay).count();
}

// Only the quota is shared here. Shard locks protect the entries themselves.
bool tryTake(std::atomic<std::size_t>& available, std::size_t amount) {
    auto space = available.load(std::memory_order_relaxed);
    while (space >= amount) {
        if (available.compare_exchange_weak(space, space - amount, std::memory_order_relaxed)) {
            return true;
        }
    }
    return false;
}
}

Cache::Cache(std::size_t capacity, std::size_t maxBytes, Locking locking, WalOptions options,
             std::chrono::seconds lfuDecay)
    : locking(locking), decayInterval(lfuDecay), capacity(capacity), maxBytes(maxBytes),
      freeSlots(capacity), freeBytes(maxBytes), wal("wal.log", options) {
    if (lfuDecay.count() < 0 || lfuDecay.count() > std::numeric_limits<std::int32_t>::max()) {
        throw std::invalid_argument("LFU decay interval is out of range");
    }
    const auto start = Clock::now();
    for (auto& shard : shards) shard.lastDecay = start;
}

bool Cache::Reservation::acquire(std::size_t previousBytes, std::size_t bytes) {
    if (!previousBytes && !tryTake(cache.freeSlots, 1)) return false;
    if (cache.maxBytes && bytes > previousBytes) {
        if (!tryTake(cache.freeBytes, bytes - previousBytes)) {
            if (!previousBytes) cache.freeSlots.fetch_add(1, std::memory_order_relaxed);
            return false;
        }
        growth = bytes - previousBytes;
    }
    slot = !previousBytes;
    return true;
}

void Cache::Reservation::commit() {
    slot = false;
    growth = 0;
}

Cache::Reservation::~Reservation() {
    if (slot) cache.freeSlots.fetch_add(1, std::memory_order_relaxed);
    if (growth) cache.freeBytes.fetch_add(growth, std::memory_order_relaxed);
}

Cache::Shard& Cache::shardFor(const std::string& key) {
    return shards[std::hash<std::string>{}(key) % shardCount];
}

// Use the same storage and LFU indexes for both lock layouts.
std::mutex& Cache::mutexFor(Shard& shard) {
    return locking == Locking::Single ? shards.front().mutex : shard.mutex;
}

Cache::AllLocks Cache::lockAll() {
    AllLocks locks;
    const auto count = locking == Locking::Single ? 1 : shards.size();
    for (std::size_t i = 0; i < count; ++i) {
        locks[i] = std::unique_lock<std::mutex>(shards[i].mutex);
    }
    return locks;
}

void Cache::age(Shard& shard, Clock::time_point now) {
    if (!decayInterval.count() || now - shard.lastDecay < decayInterval) return;
    const auto periods = (now - shard.lastDecay) / decayInterval;
    shard.lastDecay += periods * decayInterval;

    // Frequencies only decrease, so each reinserted node sorts before the
    // traversal cursor. Skip the entire frequency-one range.
    auto it = shard.ranking.lower_bound({2, 0});
    while (it != shard.ranking.end()) {
        auto node = shard.ranking.extract(it++);
        auto& entry = shard.entries.at(node.mapped());
        entry.rank.first = decayed(entry.rank.first, periods);
        node.key() = entry.rank;
        shard.ranking.insert(std::move(node));
        ++shard.counters.lfuDecays;
    }
}

void Cache::touch(Shard& shard, Entry& entry, std::uint64_t frequency) {
    auto node = shard.ranking.extract(entry.rank);
    entry.rank.first = frequency;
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

void Cache::erase(Shard& shard, Shard::Iterator it, Removal reason) {
    if (reason == Removal::Expiration) ++shard.counters.expirations;
    if (reason == Removal::Eviction) ++shard.counters.evictions;
    auto& deadlines = shard.deadlines;
    const auto index = it->second.heapIndex;
    const auto bytes = it->second.bytes;
    deadlines[index] = deadlines.back();
    deadlines.pop_back();
    if (index < deadlines.size()) shard.fixDeadline(index);
    shard.counters.usedBytes -= bytes;
    shard.ranking.erase(it->second.rank);
    shard.entries.erase(it);
    freeSlots.fetch_add(1, std::memory_order_relaxed);
    if (maxBytes) freeBytes.fetch_add(bytes, std::memory_order_relaxed);
}

void Cache::expire(Shard& shard, Clock::time_point now, Removal reason) {
    while (!shard.deadlines.empty() && shard.deadlines.front()->second.expires <= now) {
        erase(shard, shard.entries.find(shard.deadlines.front()->first), reason);
    }
}

std::vector<std::string> Cache::selectVictims(const std::string& key, std::size_t bytes,
                                               std::size_t previousBytes) const {
    // With every shard locked, no other writer can hold a reservation.
    bool needsSlot = previousBytes == 0 && freeSlots.load(std::memory_order_relaxed) == 0;
    std::size_t bytesToFree = 0;
    if (maxBytes && bytes > previousBytes) {
        const auto available = freeBytes.load(std::memory_order_relaxed);
        if (bytes - previousBytes > available) bytesToFree = bytes - previousBytes - available;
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
                std::optional<std::uint64_t> savedFrequency, std::int64_t frequencyAtMs) {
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
    std::unique_lock<std::mutex> local(mutexFor(shard));
    AllLocks all;
    Reservation reservation{*this};
    const auto expiryReason = replay ? Removal::Replay : Removal::Expiration;
    auto now = Clock::now();
    expire(shard, now, expiryReason);
    auto existing = shard.entries.find(key);
    auto previousBytes = existing == shard.entries.end() ? 0 : existing->second.bytes;
    const bool global = !reservation.acquire(previousBytes, bytes);
    if (global) {
        // Never upgrade in place. Another writer may change this key or release
        // space before lockAll completes, so repeat the lookup and capacity check.
        local.unlock();
        all = lockAll();
        now = Clock::now();
        // Compare all LFU ranks at the same instant, even if the cleaner is late.
        for (auto& part : shards) {
            expire(part, now, expiryReason);
            age(part, now);
        }
        existing = shard.entries.find(key);
        previousBytes = existing == shard.entries.end() ? 0 : existing->second.bytes;
    } else {
        age(shard, now);
    }

    const auto nowMs = unixMillis();
    const auto deadlineMs = expiresAtMs.value_or(nowMs + duration_cast<milliseconds>(ttl).count());
    if (deadlineMs <= nowMs) {
        if (existing != shard.entries.end()) erase(shard, existing, Removal::Replay);
        return false;
    }
    const auto remaining = std::min(duration_cast<milliseconds>(maxTTL), milliseconds(deadlineMs - nowMs));
    std::vector<std::string> victims;
    if (global) victims = selectVictims(key, bytes, previousBytes);
    auto frequency = existing == shard.entries.end() ? 1 : increment(existing->second.rank.first);
    if (replay && savedFrequency) {
        frequency = *savedFrequency;
        if (decayInterval.count() && frequencyAtMs > 0 && nowMs > frequencyAtMs) {
            frequency = decayed(frequency, milliseconds(nowMs - frequencyAtMs) / decayInterval);
        }
    }
    if (!replay) {
        const auto boundaryMs = decayInterval.count() ? boundaryMillis(nowMs, now - shard.lastDecay) : 0;
        wal.logSet(key, value, victims, deadlineMs, frequency, boundaryMs);
    }
    for (const auto& victim : victims) {
        auto& part = shardFor(victim);
        erase(part, part.entries.find(victim), replay ? Removal::Replay : Removal::Eviction);
    }
    if (global && !reservation.acquire(previousBytes, bytes)) {
        throw std::logic_error("Insufficient capacity after global eviction");
    }

    if (existing != shard.entries.end()) {
        auto& entry = existing->second;
        entry.value = value;
        entry.expires = now + remaining;
        entry.deadlineMs = deadlineMs;
        entry.bytes = bytes;
        shard.fixDeadline(entry.heapIndex);
        touch(shard, entry, frequency);
    } else {
        Rank rank{frequency, accessOrder.fetch_add(1, std::memory_order_relaxed)};
        Entry entry{value, now + remaining, deadlineMs, rank, bytes, shard.deadlines.size()};
        auto inserted = shard.entries.emplace(key, std::move(entry)).first;
        shard.ranking.emplace(rank, key);
        shard.deadlines.push_back(&*inserted);
        shard.fixDeadline(inserted->second.heapIndex);
    }
    shard.counters.usedBytes = shard.counters.usedBytes - previousBytes + bytes;
    if (maxBytes && previousBytes > bytes) {
        freeBytes.fetch_add(previousBytes - bytes, std::memory_order_relaxed);
    }
    reservation.commit();
    return true;
}

std::optional<json> Cache::get(const std::string& key) {
    auto& shard = shardFor(key);
    std::lock_guard<std::mutex> lock(mutexFor(shard));
    auto it = shard.entries.find(key);
    const auto now = Clock::now();
    if (it == shard.entries.end() || it->second.expires <= now) {
        if (it != shard.entries.end()) erase(shard, it, Removal::Expiration);
        ++shard.counters.misses;
        return std::nullopt;
    }
    age(shard, now);
    touch(shard, it->second, increment(it->second.rank.first));
    ++shard.counters.hits;
    return it->second.value;
}

bool Cache::del(const std::string& key, std::int8_t mode) {
    auto& shard = shardFor(key);
    std::lock_guard<std::mutex> lock(mutexFor(shard));
    auto it = shard.entries.find(key);
    if (it == shard.entries.end()) return false;
    const bool live = it->second.expires > Clock::now();
    if (mode == 0 && live) wal.logDel(key);
    const auto reason = live ? Removal::Delete : Removal::Expiration;
    erase(shard, it, mode == 0 ? reason : Removal::Replay);
    return live;
}

void Cache::ttlExpire() {
    for (auto& shard : shards) {
        std::lock_guard<std::mutex> lock(mutexFor(shard));
        const auto now = Clock::now();
        expire(shard, now);
        age(shard, now);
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
    result.lfuDecaySeconds = decayInterval.count();
    for (auto& shard : shards) {
        expire(shard, now);
        result.size += shard.entries.size();
        result.usedBytes += shard.counters.usedBytes;
        result.hits += shard.counters.hits;
        result.misses += shard.counters.misses;
        result.evictions += shard.counters.evictions;
        result.expirations += shard.counters.expirations;
        result.lfuDecays += shard.counters.lfuDecays;
    }
    return result;
}

void Cache::compact() {
    auto locks = lockAll();
    const auto now = Clock::now();
    const auto nowMs = unixMillis();
    WAL::Snapshot snapshot;
    snapshot.reserve(capacity - freeSlots.load(std::memory_order_relaxed));
    for (auto& shard : shards) {
        expire(shard, now);
        age(shard, now);
        const auto boundaryMs = decayInterval.count() ? boundaryMillis(nowMs, now - shard.lastDecay) : 0;
        for (const auto& [key, entry] : shard.entries) {
            snapshot.push_back({key, entry.value, entry.deadlineMs, entry.rank.first,
                                entry.rank.second, boundaryMs});
        }
    }
    // Queue the cut while all mutations are excluded. The WAL thread performs
    // the file I/O, followed by any writes admitted after these locks release.
    wal.compact(std::move(snapshot));
}
