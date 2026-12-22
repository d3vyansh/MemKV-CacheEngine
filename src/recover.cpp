#include "recover.h"

#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <sstream>
#include <stdexcept>
#include <utility>

namespace {
// Convert space-delimited logs to the same shape as current records.
json parseRecord(const std::string& line) {
    const auto first = line.find_first_not_of(" \t\r");
    if (first == std::string::npos) return nullptr;
    if (line[first] == '{') return json::parse(line, nullptr, false);

    std::istringstream input(line);
    std::string op, key;
    input >> op >> key;
    if (key.empty()) return json::value_t::discarded;
    if (op == "SET") {
        std::string value;
        std::getline(input, value);
        auto parsed = json::parse(value, nullptr, false);
        if (parsed.is_discarded()) return parsed;
        return {{"op", op}, {"key", key}, {"value", std::move(parsed)}};
    }
    std::string extra;
    if (op != "DEL" || input >> extra) return json::value_t::discarded;
    return {{"op", op}, {"key", key}};
}

void replay(Cache& cache, const json& record) {
    if (record.is_null()) return;
    const auto key = record.at("key").get<std::string>();
    const auto op = record.at("op").get<std::string>();
    if (op == "DEL") {
        cache.del(key, 1);
        return;
    }
    if (op != "SET") throw std::invalid_argument("unknown operation");

    // Validate the whole SET before applying its eviction.
    const auto& value = record.at("value");
    std::optional<std::int64_t> expiresAtMs;
    if (record.contains("expires_at_ms")) {
        const auto& expiry = record.at("expires_at_ms");
        if (!expiry.is_number_integer() ||
            (expiry.is_number_unsigned() && expiry.get<std::uint64_t>() > std::numeric_limits<std::int64_t>::max())) {
            throw std::invalid_argument("invalid expiration timestamp");
        }
        expiresAtMs = expiry.get<std::int64_t>();
    }
    std::optional<std::uint64_t> frequency;
    if (record.contains("frequency")) {
        const auto& saved = record.at("frequency");
        if (!saved.is_number_unsigned() || saved == 0) {
            throw std::invalid_argument("invalid snapshot frequency");
        }
        frequency = saved.get<std::uint64_t>();
    }
    std::int64_t frequencyAtMs = 0;
    if (record.contains("lfu_at_ms")) {
        const auto& timestamp = record.at("lfu_at_ms");
        if (!frequency || !timestamp.is_number_unsigned() ||
            timestamp.get<std::uint64_t>() > std::numeric_limits<std::int64_t>::max()) {
            throw std::invalid_argument("invalid LFU timestamp");
        }
        frequencyAtMs = timestamp.get<std::int64_t>();
    }
    if (record.contains("evicted")) {
        const auto& evicted = record.at("evicted");
        if (evicted.is_array()) {
            // Decode every key before applying any part of a multi-key eviction.
            const auto keys = evicted.get<std::vector<std::string>>();
            for (const auto& victim : keys) cache.del(victim, 1);
        } else {
            cache.del(evicted.get<std::string>(), 1);
        }
    }
    cache.set(key, value, 1, expiresAtMs, Cache::defaultTTL, frequency, frequencyAtMs);
}
}

void Recover(Cache& cache) {
    const std::string filename = "wal.log";
    std::ifstream file(filename, std::ios::binary);
    if (!file) throw std::runtime_error("Cannot open wal.log for recovery");

    std::string line;
    std::size_t lineNumber = 0;
    std::uintmax_t offset = 0;
    while (std::getline(file, line)) {
        ++lineNumber;
        const bool unterminated = file.eof();
        const auto location = "wal.log line " + std::to_string(lineNumber);
        const auto record = parseRecord(line);
        if (record.is_discarded()) {
            if (!unterminated) throw std::runtime_error(location + ": malformed record");
            file.close();
            std::filesystem::resize_file(filename, offset);
            std::cerr << "Removed interrupted write at " << location << '\n';
            return;
        }
        try {
            replay(cache, record);
        } catch (const std::exception& error) {
            throw std::runtime_error(location + ": " + error.what());
        }

        if (unterminated) {
            // Preserve a complete final record and separate it from the next append.
            file.close();
            std::ofstream append(filename, std::ios::binary | std::ios::app);
            append << '\n';
            if (!append.flush()) throw std::runtime_error("Cannot terminate " + location);
            return;
        }
        offset += line.size() + 1; // Binary mode counts both bytes of a CRLF ending.
    }
    if (file.bad() || !file.eof()) throw std::runtime_error("Error reading wal.log");
}
