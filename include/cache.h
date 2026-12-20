#pragma once
#include <unordered_map>
#include <string> 
#include <mutex>
#include "json.hpp"
#include <chrono>
#include <cstdint>
#include <optional>
#include <list>
#include <limits>
#include <set>
#include "wal.h"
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
    private: 
        std::unordered_map<std::string, json> cache_map;
        std::mutex mtx;
        std::unordered_map<std::string, std::chrono::steady_clock::time_point> expiration_map;
        //std::list<std::string> lru_list;
        size_t max_size = 1000;
        //std::unordered_map<std::string, std::list<std::string>::iterator> lru_map;
        std:: unordered_map< std::string , std::int32_t> freq ; 
        std:: unordered_map<std::int32_t , std::list< std:: string>> flist ; 
        std:: unordered_map<std::string, std::list<std::string> ::iterator> itlist ; 
        std:: set<std::int32_t> freqSet ; 
        WAL wal ;
        CacheMetrics counters;

        //std::int32_t min_freq ; 

        bool isExpired(const std::string &key);
        void touchKey(const std::string &key);
        enum class Removal { Delete, Eviction, Expiration, Replay };
        void eraseUnlocked(const std::string& key, Removal reason);
        void expireUnlocked();
        std::string leastFrequentKey() const;

    public:
        Cache(size_t cap = 100): max_size(cap), wal("wal.log") {} ;
        ~Cache() = default ;  
        
        
        static constexpr std::chrono::seconds defaultTTL{300};
        static constexpr std::chrono::seconds maxTTL{std::numeric_limits<std::int32_t>::max()};

        void set(const std::string& key, const json& value, std::int8_t mode,
                 std::optional<std::int64_t> expiresAtMs = std::nullopt,
                 std::chrono::seconds ttl = defaultTTL);
        std::optional<json> get( const std::string &key  ) ; 
        bool del(const std::string& key, std::int8_t mode);
        void ttlExpire() ; 
        CacheMetrics metrics();
        void LFUevict() ; 

    //    std::unordered_map<std::string, std::chrono::steady_clock::time_point> get_exp_map(); 
    //    std::unordered_map<std::string, json> get_cache_map() ; 
       






};
