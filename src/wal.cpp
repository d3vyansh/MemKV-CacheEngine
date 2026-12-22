#include "wal.h"

#include <algorithm>
#include <cerrno>
#include <filesystem>
#include <iostream>
#include <system_error>
#include <utility>

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#include <io.h>
#else
#include <fcntl.h>
#include <unistd.h>
#endif

using json = nlohmann::json;

namespace {
void writeRecord(std::FILE* file, const std::string& line) {
    if (std::fwrite(line.data(), 1, line.size(), file) != line.size() ||
        std::fputc('\n', file) == EOF || std::ferror(file)) {
        throw std::system_error(errno, std::generic_category(), "WAL append");
    }
}

void flush(std::FILE* file, bool sync) {
    if (std::fflush(file) != 0) throw std::system_error(errno, std::generic_category(), "WAL flush");
    if (!sync) return;
#ifdef _WIN32
    const int result = _commit(_fileno(file));
#else
    const int result = ::fsync(fileno(file));
#endif
    if (result != 0) throw std::system_error(errno, std::generic_category(), "WAL sync");
}

#ifndef _WIN32
void syncParent(const std::string& filename) {
    auto path = std::filesystem::path(filename).parent_path();
    if (path.empty()) path = ".";
    const int fd = ::open(path.c_str(), O_RDONLY | O_DIRECTORY);
    if (fd < 0) throw std::system_error(errno, std::generic_category(), "Open WAL directory");
    const int result = ::fsync(fd);
    const int error = errno;
    ::close(fd);
    if (result != 0) throw std::system_error(error, std::generic_category(), "Sync WAL directory");
}
#endif
}

WAL::WAL(const std::string& filename, WalOptions options)
    : filename(filename), options(options), out(std::fopen(filename.c_str(), "ab"), std::fclose) {
    if (!options.queueBytes) throw std::invalid_argument("WAL queue size must be positive");
    if (!out) throw std::runtime_error("Cannot open " + filename + " for append");
    growth = std::filesystem::file_size(filename);
#ifndef _WIN32
    if (options.sync) syncParent(filename);
#endif
    worker_thread = std::thread(&WAL::worker, this);
}

WAL::~WAL() {
    {
        std::lock_guard<std::mutex> lock(mtx);
        stop = true;
    }
    cv.notify_one();
    worker_thread.join();
}

void WAL::logSet(const std::string& key, const json& value,
                 const std::vector<std::string>& evicted, std::int64_t expiresAtMs,
                 std::uint64_t frequency, std::int64_t frequencyAtMs) {
    json record = {{"op", "SET"}, {"key", key}, {"value", value}, {"expires_at_ms", expiresAtMs}};
    if (frequencyAtMs && frequency > 1) {
        record["frequency"] = frequency;
        record["lfu_at_ms"] = frequencyAtMs;
    }
    if (evicted.size() == 1) record["evicted"] = evicted.front();
    if (evicted.size() > 1) record["evicted"] = evicted;
    enqueue(record.dump());
}

void WAL::logDel(const std::string& key) {
    enqueue(json({{"op", "DEL"}, {"key", key}}).dump());
}

WalStats WAL::stats() {
    std::lock_guard<std::mutex> lock(mtx);
    return counters;
}

bool WAL::needsCompaction() {
    std::lock_guard<std::mutex> lock(mtx);
    return !counters.failed && !snapshotPending && growth >= compactAfter;
}

void WAL::compact(Snapshot snapshot) {
    std::unique_lock<std::mutex> lock(mtx);
    progress.wait(lock, [&] { return counters.failed || !snapshotPending; });
    if (counters.failed) throw std::runtime_error("WAL writer failed");
    queue.emplace(std::move(snapshot));
    snapshotPending = true;
    growth = 0;
    cv.notify_one();
}

void WAL::enqueue(std::string record) {
    if (record.size() >= options.queueBytes) throw RecordTooLarge();
    const auto bytes = record.size() + 1; // Include the newline.
    std::unique_lock<std::mutex> lock(mtx);
    const auto ready = [&] {
        return counters.failed || bytes <= options.queueBytes - counters.pendingBytes;
    };
    if (!ready()) ++counters.waits;
    progress.wait(lock, ready);
    if (counters.failed) throw std::runtime_error("WAL writer failed");
    queue.emplace(std::move(record));
    counters.pendingBytes += bytes;
    counters.peakBytes = std::max(counters.peakBytes, counters.pendingBytes);
    growth += bytes;
    const auto ticket = ++submitted;
    cv.notify_one();

    // Concurrent writers can share one sync. The worker never takes cache locks.
    if (options.sync) {
        progress.wait(lock, [&] { return counters.failed || completed >= ticket; });
        if (completed < ticket) throw std::runtime_error("WAL sync failed");
    }
}

void WAL::replaceLog(Snapshot& snapshot) {
    std::sort(snapshot.begin(), snapshot.end(), [](const auto& a, const auto& b) {
        return a.lastAccess < b.lastAccess;
    });
    const auto temporary = filename + ".tmp";
    File next(std::fopen(temporary.c_str(), "wb"), std::fclose);
    if (!next) throw std::runtime_error("Cannot open " + temporary);
    for (const auto& entry : snapshot) {
        json record = {{"op", "SET"}, {"key", entry.key}, {"value", entry.value},
                       {"expires_at_ms", entry.deadlineMs}, {"frequency", entry.frequency}};
        if (entry.frequencyAtMs && entry.frequency > 1) record["lfu_at_ms"] = entry.frequencyAtMs;
        writeRecord(next.get(), record.dump());
    }
    flush(next.get(), true);
    if (std::fclose(next.release()) != 0) throw std::runtime_error("Cannot close " + temporary);

    // Keep the old log intact until the complete snapshot is ready to install.
    if (std::fclose(out.release()) != 0) throw std::runtime_error("Cannot close " + filename);
    std::error_code error;
#ifdef _WIN32
    if (!MoveFileExA(temporary.c_str(), filename.c_str(),
                     MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH)) {
        error = std::error_code(GetLastError(), std::system_category());
    }
#else
    std::filesystem::rename(temporary, filename, error);
    if (!error) syncParent(filename);
#endif
    out.reset(std::fopen(filename.c_str(), "ab"));
    if (!out) throw std::runtime_error("Cannot reopen " + filename);
    if (error) throw std::system_error(error, "Cannot install WAL snapshot");
}

void WAL::worker() try {
    std::queue<Job> batch;
    while (true) {
        std::uint64_t lastTicket;
        {
            std::unique_lock<std::mutex> lock(mtx);
            cv.wait(lock, [&] { return !queue.empty() || stop; });
            if (queue.empty()) return;
            batch.swap(queue);
            lastTicket = submitted;
        }

        std::size_t bytes = 0;
        bool hadSnapshot = false;
        while (!batch.empty()) {
            auto& job = batch.front();
            if (auto* line = std::get_if<std::string>(&job)) {
                writeRecord(out.get(), *line);
                bytes += line->size() + 1;
            } else {
                hadSnapshot = true;
                flush(out.get(), options.sync);
                try {
                    replaceLog(std::get<Snapshot>(job));
                } catch (const std::exception& error) {
                    // Staging failures leave the old log usable. Losing the append
                    // handle or failing to sync a completed rename is fatal.
                    if (!out) throw;
                    std::cerr << "WAL compaction failed: " << error.what() << '\n';
                    std::lock_guard<std::mutex> lock(mtx);
                    growth = compactAfter;
                }
            }
            batch.pop();
        }
        flush(out.get(), options.sync);
        {
            std::lock_guard<std::mutex> lock(mtx);
            counters.pendingBytes -= bytes;
            completed = lastTicket;
            if (hadSnapshot) snapshotPending = false;
        }
        progress.notify_all();
    }
} catch (const std::exception& error) {
    {
        std::lock_guard<std::mutex> lock(mtx);
        counters.failed = true;
    }
    progress.notify_all();
    std::cerr << "WAL writer failed: " << error.what() << ". Rejecting subsequent writes.\n";
}

