#include "server.h"
#include "ttl.h"
#include "httplib.h"

#include <algorithm>
#include <atomic>
#include <charconv>
#include <chrono>
#include <filesystem>
#include <future>
#include <iomanip>
#include <iostream>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace {
using Clock = std::chrono::steady_clock;
namespace fs = std::filesystem;
constexpr std::size_t keys = 1024;
constexpr std::size_t warmup = 100;

// Cache opens wal.log relative to the working directory. Keep each run isolated.
struct ScratchDirectory {
    const fs::path origin = fs::current_path();
    const fs::path path = fs::absolute(fs::temp_directory_path()) /
        ("memkv-bench-" + std::to_string(Clock::now().time_since_epoch().count()));

    ScratchDirectory() {
        if (!fs::create_directory(path)) throw std::runtime_error("Cannot create temporary directory");
        fs::current_path(path);
    }

    ~ScratchDirectory() {
        std::error_code ec;
        fs::current_path(origin, ec);
        fs::remove(path / "wal.log", ec);
        fs::remove(path / "wal.log.tmp", ec);
        fs::remove(path, ec);
    }
};

struct Operation {
    std::string key;
    std::size_t value;
    bool write;
    std::string request;
};

std::vector<Operation> plan(std::string_view workload, std::size_t count) {
    std::mt19937 random(42);
    const bool unique = workload == "insert" || workload == "evict";
    std::vector<Operation> ops;
    ops.reserve(count);
    for (std::size_t i = 0; i < count; ++i) {
        auto id = unique ? keys + i : random() % keys;
        if (workload == "hot" && i % 10 != 0) id = 0;
        const bool write = unique || workload == "overwrite" || (workload == "mixed" && i % 5 == 0);
        auto key = "k" + std::to_string(id);
        auto request = write ? json({{"key", key}, {"value", id}}).dump() : "/get?key=" + key;
        ops.push_back({std::move(key), id, write, std::move(request)});
    }
    return ops;
}

void httpRequest(httplib::Client& client, const Operation& op) {
    auto response = op.write ? client.Post("/set", op.request, "application/json")
                             : client.Get(op.request);
    if (!response) throw std::runtime_error(httplib::to_string(response.error()));
    const auto body = json::parse(response->body);
    if (response->status != 200 || body.at("status") != "ok" ||
        (!op.write && body.at("value") != op.value)) {
        throw std::runtime_error("Unexpected HTTP response: " + response->body);
    }
}

struct Result {
    double rate;
    double p50, p95, p99;
};

Result measure(Cache& cache, int port, const std::vector<Operation>& ops, int workers) {
    // Use disjoint ranges of the same deterministic trace in both lock configurations.
    std::vector<double> latency(ops.size());
    std::atomic<int> ready{0};
    std::vector<std::future<Clock::time_point>> jobs;
    std::promise<void> start;
    auto gate = start.get_future().share();
    for (int worker = 0; worker < workers; ++worker) {
        jobs.push_back(std::async(std::launch::async, [&, worker, gate] {
            const auto first = ops.size() * worker / workers;
            const auto last = ops.size() * (worker + 1) / workers;
            ++ready;
            gate.get();
            std::optional<httplib::Client> client;
            if (port) {
                client.emplace("127.0.0.1", port);
                client->set_keep_alive(true);
                client->set_tcp_nodelay(true);
                client->set_read_timeout(15);
            }
            for (auto i = first; i < last; ++i) {
                const auto& op = ops[i];
                const auto before = Clock::now();
                if (client) {
                    httpRequest(*client, op);
                } else if (op.write) {
                    // Use the existing replay path to isolate cache work from WAL writes.
                    if (!cache.set(op.key, op.value, 1)) throw std::runtime_error("Rejected SET");
                } else if (cache.get(op.key) != json(op.value)) {
                    throw std::runtime_error("Unexpected GET result");
                }
                latency[i] = std::chrono::duration<double, std::micro>(Clock::now() - before).count();
            }
            return Clock::now();
        }));
    }
    while (ready.load() != workers) std::this_thread::yield();
    const auto begin = Clock::now();
    start.set_value();
    auto end = begin;
    for (auto& job : jobs) end = std::max(end, job.get());
    const double elapsed = std::chrono::duration<double>(end - begin).count();
    std::sort(latency.begin(), latency.end());
    auto percentile = [&](int p) { return latency[(latency.size() * p + 99) / 100 - 1]; };
    return {ops.size() / elapsed, percentile(50), percentile(95), percentile(99)};
}

Result trial(std::string_view workload, const std::vector<Operation>& ops, int workers,
             Cache::Locking locking, bool http) {
    const bool growing = workload == "insert";
    const auto capacity = growing ? keys + ops.size() : keys;
    Cache cache(capacity, 0, locking);
    for (std::size_t i = 0; i < keys; ++i) cache.set("k" + std::to_string(i), i, 1);

    auto run = [&](int port) {
        if (port) {
            httplib::Client client("127.0.0.1", port);
            client.set_keep_alive(true);
            for (std::size_t i = 0; i < warmup; ++i) {
                httpRequest(client, {"k0", 0, false, "/get?key=k0"});
            }
        } else {
            for (std::size_t i = 0; i < warmup; ++i) cache.get("k0");
        }
        const auto result = measure(cache, port, ops, workers);
        const auto stats = cache.metrics();
        const auto reads = std::count_if(ops.begin(), ops.end(), [](const auto& op) { return !op.write; });
        if (stats.hits != warmup + reads || stats.misses || stats.size != capacity ||
            (http && workload == "evict" && stats.evictions != ops.size())) {
            throw std::runtime_error("Cache metrics do not match the workload");
        }
        return result;
    };
    if (!http) return run(0);

    TTLCleaner cleaner(cache);
    httplib::Server server;
    configure_server(server, cache);
    const int port = server.bind_to_any_port("127.0.0.1");
    if (port <= 0) throw std::runtime_error("Cannot bind benchmark server");
    auto listener = std::async(std::launch::async, [&server] { return server.listen_after_bind(); });
    server.wait_until_ready();
    Result result;
    try {
        result = run(port);
    } catch (...) {
        server.stop();
        throw;
    }
    server.stop();
    if (!listener.get()) throw std::runtime_error("Listener failed");
    return result;
}

int positive(std::string_view arg) {
    int n = 0;
    const auto end = arg.data() + arg.size();
    auto parsed = std::from_chars(arg.data(), end, n);
    if (parsed.ec != std::errc{} || parsed.ptr != end || n <= 0) {
        throw std::invalid_argument("Expected a positive integer");
    }
    return n;
}
} // namespace

int main(int argc, char** argv) try {
    const std::string_view layer = argc > 1 ? argv[1] : "both";
    const int requests = argc > 2 ? positive(argv[2]) : 10000;
    const int repeats = argc > 3 ? positive(argv[3]) : 1;
    if (argc > 4 || (layer != "core" && layer != "http" && layer != "both") || requests < 32) {
        throw std::invalid_argument("Usage: memkv_benchmark [core|http|both] [requests >= 32] [repeats]");
    }

    ScratchDirectory scratch;
    std::cout << "layer,workload,workers,locks,trial,requests,ops_per_sec,p50_us,p95_us,p99_us\n";
    for (const std::string_view mode : {"core", "http"}) {
        if (layer != "both" && layer != mode) continue;
        for (const std::string_view workload : {"read", "mixed", "overwrite", "insert", "evict", "hot"}) {
            const auto ops = plan(workload, requests);
            for (int workers : {1, 2, 4, 8, 16, 32}) {
                for (int repeat = 0; repeat < repeats; ++repeat) {
                    for (int pass = 0; pass < 2; ++pass) {
                        const bool single = (repeat + pass) % 2 == 0;
                        const auto layout = single ? Cache::Locking::Single : Cache::Locking::Sharded;
                        auto result = trial(workload, ops, workers, layout, mode == "http");
                        fs::remove("wal.log");
                        std::cout << mode << ',' << workload << ',' << workers << ','
                                  << (single ? 1 : 16) << ',' << repeat + 1 << ',' << requests << ','
                                  << std::fixed << std::setprecision(0) << result.rate << ','
                                  << std::setprecision(3) << result.p50 << ',' << result.p95 << ','
                                  << result.p99 << std::endl;
                    }
                }
            }
        }
    }
} catch (const std::exception& error) {
    std::cerr << "Benchmark failed: " << error.what() << '\n';
    return 1;
}
