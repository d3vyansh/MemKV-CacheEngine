#include "recover.h"

#include <mutex> 
#include <string>
#include <fstream>
#include <sstream>

void Recover(Cache& cache){
    const std::string filename = "wal.log" ; 

    std::ifstream file(filename);
    if (!file.is_open()) {
        return;
    }


    std::string line;
    while (std::getline(file, line)) {
        if (!line.empty() && line.front() == '{') {
            const auto record = nlohmann::json::parse(line);
            const auto key = record.at("key").get<std::string>();
            if (record.at("op") == "SET") {
                if (record.contains("evicted")) {
                    cache.del(record.at("evicted").get<std::string>(), 1);
                }
                std::optional<std::int64_t> expiresAtMs;
                if (record.contains("expires_at_ms")) {
                    expiresAtMs = record.at("expires_at_ms").get<std::int64_t>();
                }
                cache.set(key, record.at("value"), 1, expiresAtMs);
            } else if (record.at("op") == "DEL") {
                cache.del(key, 1);
            }
            continue;
        }

        // Older logs contain space-delimited SET and DEL entries.
        std::istringstream iss(line);
        std::string op, key, value;
        iss >> op;

        if (op == "SET") {
            iss >> key;
            std::getline(iss, value);
            nlohmann::json json_value = nlohmann::json::parse(value);

            cache.set(key, json_value , 1 );
            // Handle SET operation
        } else if (op == "DEL") {
            iss >> key;
            // Handle DEL operation
            cache.del(key, 1 ) ; 
        }
    }

    file.close();
}
