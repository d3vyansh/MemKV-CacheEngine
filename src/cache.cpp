#include "cache.h"
#include <algorithm>
#include <iostream>
#include <chrono>
#include <optional>
#include "json.hpp"
#include <mutex>
#include "wal.h"
using json = nlohmann::json;

bool Cache::isExpired(const std:: string &key){
    // This method assumes the mutex is already locked by the caller
    auto it = expiration_map.find(key);
    if(it != expiration_map.end()){
        auto now = std::chrono::steady_clock::now();
        if(now >= it->second){
            return true;
        }
    }
    return false;
}

void Cache::set(const std::string& key, const json& value, std::int8_t mode,
                std::optional<std::int64_t> expiresAtMs) {
    using namespace std::chrono;
    std::lock_guard<std::mutex> lock(mtx);
    if (max_size == 0) return;

    // Persist wall time across restarts, then measure the remaining TTL monotonically.
    const auto start = steady_clock::now();
    const auto nowMs = duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
    constexpr auto ttl = duration_cast<milliseconds>(minutes(5));
    const auto deadlineMs = expiresAtMs.value_or(nowMs + ttl.count());
    if (deadlineMs <= nowMs) {
        // An expired overwrite still supersedes an earlier value for this key.
        eraseUnlocked(key);
        return;
    }
    const auto remaining = std::min(ttl, milliseconds(deadlineMs - nowMs));

    std::optional<std::string> evicted;
    if (cache_map.size() >= max_size && cache_map.find(key) == cache_map.end()) {
        evicted = leastFrequentKey();
    }
    if (mode == 0) wal.logSet(key, value, evicted, deadlineMs);
    if (evicted) eraseUnlocked(*evicted);

    cache_map[key] = value;
    expiration_map[key] = start + remaining;
    touchKey(key);
}

std::optional<json> Cache::get ( const std::string &key){
    std::lock_guard<std::mutex> lock(mtx) ;     
    auto it = cache_map.find(key) ; 
    if(it == cache_map.end()) return std::nullopt ;
    if ( isExpired(key)) return std::nullopt ;
    touchKey(key) ;
    return it->second ;
    

}

void Cache::del(const std::string &key , std::int8_t mode) {
    std::lock_guard<std::mutex> lock(mtx);
    if (mode == 0) wal.logDel(key);
    eraseUnlocked(key);
}

void Cache::eraseUnlocked(const std::string& key) {
    cache_map.erase(key);
    expiration_map.erase(key);

    if (freq.find(key) != freq.end()) {
        int f = freq[key];

        flist[f].erase(itlist[key]);

        if (flist[f].empty()) {
            flist.erase(f);
            freqSet.erase(f);
        }

        freq.erase(key);
        itlist.erase(key);
    }
}

void Cache::ttlExpire() {
    std::lock_guard<std::mutex> lock(mtx);
    for (auto it = expiration_map.begin(); it != expiration_map.end(); ) {
        if (isExpired(it->first)) {
            const std::string key = it->first;
            if (freq.find(key) != freq.end()) {
                int frequency = freq[key] ;
                auto fit = flist.find(frequency);
                if (fit != flist.end()) {
                    fit->second.erase(itlist[key]);

                    if (fit->second.empty()) {
                        flist.erase(frequency);
                        freqSet.erase(frequency);
                    }
                }
                freq.erase(key);
                itlist.erase(key);
            }
            cache_map.erase(key);
            it = expiration_map.erase(it);

        } else {
            ++it;
        }
    }
}

void Cache::touchKey(const std::string &key) {
    // if(lru_map.find(key) != lru_map.end()){
    //     lru_list.erase(lru_map[key]) ; 
    // }

    // lru_list.push_front(key) ;
    // lru_map[key] = lru_list.begin() ;
    std::int32_t frequency = 0;

    if (freq.find(key) != freq.end()) {
        frequency = freq[key];
    }

    // remove from old freq bucket (if exists)
    if (frequency != 0) {
        auto it = flist.find(frequency);
        if (it != flist.end()) {
            it->second.erase(itlist[key]);

            if (it->second.empty()) {
                flist.erase(frequency);
                freqSet.erase(frequency);
            }
        }
    }
    frequency++;
    freq[key] = frequency;
    flist[frequency].push_front(key);
    freqSet.insert(frequency);
    itlist[key] = flist[frequency].begin();
}

std::string Cache::leastFrequentKey() const {
    return flist.at(*freqSet.begin()).back();
}

void Cache::LFUevict() {
    std::lock_guard<std::mutex> lock(mtx);
    if (!freqSet.empty()) {
        const auto key = leastFrequentKey();
        wal.logDel(key);
        eraseUnlocked(key);
    }
}
