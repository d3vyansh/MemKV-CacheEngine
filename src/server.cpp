#include "server.h"
#include "httplib.h"

#include <atomic>
#include <charconv>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <future>
#include <iostream>
#include <stdexcept>
#include <string_view>

namespace {
using httplib::Request;
using httplib::Response;

static_assert(std::atomic<bool>::is_always_lock_free);
std::atomic<bool> shutdownRequested{false};

void requestShutdown(int) {
    // Socket operations and thread joins belong outside the signal handler.
    shutdownRequested.store(true, std::memory_order_relaxed);
}

int serverPort() {
    const char* configured = std::getenv("PORT");
    if (!configured) return 8080;

    const std::string_view text(configured);
    int port = 0;
    const auto end = text.data() + text.size();
    const auto result = std::from_chars(text.data(), end, port);
    if (result.ec != std::errc{} || result.ptr != end || port < 1 || port > 65535) {
        throw std::invalid_argument("PORT must be an integer from 1 to 65535");
    }
    return port;
}

void respond(Response& res, int status, const json& body) {
    res.status = status;
    res.set_content(body.dump(), "application/json");
}

void badRequest(Response& res, const std::string& message) {
    respond(res, 400, {{"status", "error"}, {"message", message}});
}

std::string bodyKey(const json& body) {
    if (!body.contains("key") || !body.at("key").is_string()) return {};
    return body.at("key").get<std::string>();
}

std::string requestKey(const Request& req) {
    if (req.has_param("key")) {
        if (req.get_param_value_count("key") != 1) return {};
        return req.get_param_value("key");
    }
    // Older clients send a JSON body with GET.
    return bodyKey(json::parse(req.body, nullptr, false));
}

}

void configure_server(httplib::Server& server, Cache& cache) {
    // Send small JSON bodies promptly after the headers on keep-alive connections.
    server.set_tcp_nodelay(true);
    server.Post("/set", [&cache](const Request& req, Response& res) {
        const auto body = json::parse(req.body, nullptr, false);
        if (!body.is_object()) return badRequest(res, "Expected a JSON object");
        const auto key = bodyKey(body);
        if (key.empty()) return badRequest(res, "Expected a nonempty string key");
        if (!body.contains("value")) return badRequest(res, "Missing value");

        auto ttl = Cache::defaultTTL;
        if (body.contains("ttl_seconds")) {
            const auto& seconds = body.at("ttl_seconds");
            if (!seconds.is_number_unsigned() || seconds == 0 ||
                seconds.get<std::uint64_t>() > Cache::maxTTL.count()) {
                return badRequest(res, "ttl_seconds must be an integer from 1 to " +
                                       std::to_string(Cache::maxTTL.count()));
            }
            ttl = std::chrono::seconds(seconds.get<std::int64_t>());
        }

        if (!cache.set(key, body.at("value"), 0, std::nullopt, ttl)) {
            return respond(res, 413, {{"status", "error"}, {"message", "Entry exceeds cache capacity"}});
        }
        respond(res, 200, {{"status", "ok"}});
    });

    server.Get("/get", [&cache](const Request& req, Response& res) {
        const auto key = requestKey(req);
        if (key.empty()) return badRequest(res, "Expected a nonempty string key");
        const auto value = cache.get(key);
        if (!value) return respond(res, 404, {{"status", "not_found"}});
        respond(res, 200, {{"status", "ok"}, {"value", *value}});
    });

    const auto deleteKey = [&cache](const Request& req, Response& res) {
        const auto key = requestKey(req);
        if (key.empty()) return badRequest(res, "Expected a nonempty string key");
        if (!cache.del(key, 0)) return respond(res, 404, {{"status", "not_found"}});
        respond(res, 200, {{"status", "ok"}});
    };
    server.Delete("/delete", deleteKey);

    // cpp-httplib waits for EOF on unframed DELETE and POST requests.
    // Handle bodyless requests before it starts reading from the socket.
    server.set_pre_routing_handler([deleteKey](const Request& req, Response& res) {
        using Result = httplib::Server::HandlerResponse;
        if (req.has_header("Content-Length") || req.has_header("Transfer-Encoding")) {
            return Result::Unhandled;
        }
        if (req.method == "DELETE" && req.path == "/delete") {
            deleteKey(req, res);
            return Result::Handled;
        }
        if (req.method == "POST" && req.path == "/set") {
            badRequest(res, "Expected a JSON object");
            return Result::Handled;
        }
        return Result::Unhandled;
    });

    server.Get("/metrics", [&cache](const Request&, Response& res) {
        const auto stats = cache.metrics();
        const auto wal = cache.walStats();
        respond(res, 200, {{"hits", stats.hits}, {"misses", stats.misses},
                           {"hit_ratio", stats.hitRatio()}, {"evictions", stats.evictions},
                           {"expirations", stats.expirations}, {"size", stats.size},
                           {"lfu_decay_seconds", stats.lfuDecaySeconds}, {"lfu_decays", stats.lfuDecays},
                           {"capacity", stats.capacity}, {"used_bytes", stats.usedBytes},
                           {"max_bytes", stats.maxBytes}, {"wal_pending_bytes", wal.pendingBytes},
                           {"wal_peak_bytes", wal.peakBytes}, {"wal_waits", wal.waits},
                           {"wal_failed", wal.failed}});
    });

    const auto start = std::chrono::steady_clock::now();
    server.Get("/health", [start](const Request&, Response& res) {
        const auto elapsed = std::chrono::steady_clock::now() - start;
        const auto uptime = std::chrono::duration_cast<std::chrono::seconds>(elapsed);
        respond(res, 200, {{"status", "ok"}, {"uptime_seconds", uptime.count()}});
    });

    server.set_exception_handler([](const Request&, Response& res, std::exception_ptr error) {
        try {
            std::rethrow_exception(error);
        } catch (const WAL::RecordTooLarge& e) {
            respond(res, 413, {{"status", "error"}, {"message", e.what()}});
        } catch (...) {
            respond(res, 500, {{"status", "error"}, {"message", "Internal server error"}});
        }
    });
}

void start_server(Cache& cache) {
    const int port = serverPort();
    httplib::Server server;
    configure_server(server, cache);
    // The library defaults to SO_REUSEPORT on Linux, which can split traffic
    // between independent caches listening on the same port.
    server.set_socket_options([](socket_t socket) {
#ifdef _WIN32
        httplib::detail::set_socket_opt(socket, SOL_SOCKET, SO_EXCLUSIVEADDRUSE, 1);
#else
        httplib::detail::set_socket_opt(socket, SOL_SOCKET, SO_REUSEADDR, 1);
#endif
    });

    std::signal(SIGINT, requestShutdown);
    std::signal(SIGTERM, requestShutdown);
    if (!server.bind_to_port("0.0.0.0", port)) {
        throw std::runtime_error("Cannot bind to port " + std::to_string(port));
    }

    std::cout << "Starting Cache Server on port " << port << "..." << std::endl;
    auto listener = std::async(std::launch::async, [&server] { return server.listen_after_bind(); });
    while (listener.wait_for(std::chrono::milliseconds(100)) != std::future_status::ready) {
        if (shutdownRequested.load(std::memory_order_relaxed) && server.is_running()) {
            server.stop();
            break;
        }
    }
    if (!listener.get()) throw std::runtime_error("HTTP listener failed");
}
