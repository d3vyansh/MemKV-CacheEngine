#pragma once
#include <unordered_map>
#include <string> 
#include <mutex>
#include "json.hpp"
#include <chrono>
#include <optional>
#include <list>
#include <limits>
#include <set>
#include "wal.h"
using json = nlohmann::json;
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

        //std::int32_t min_freq ; 

        bool isExpired(const std::string &key);
        void touchKey(const std::string &key);
        void eraseUnlocked(const std::string& key);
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
        void LFUevict() ; 

    //    std::unordered_map<std::string, std::chrono::steady_clock::time_point> get_exp_map(); 
    //    std::unordered_map<std::string, json> get_cache_map() ; 
       






};
