#include "ttl.h"
#include <chrono>

TTLCleaner::TTLCleaner(Cache& cache)
    : worker([&cache, done = stop.get_future()] {
          while (done.wait_for(std::chrono::seconds(1)) == std::future_status::timeout) {
              cache.ttlExpire();
          }
      }) {}

TTLCleaner::~TTLCleaner() {
    stop.set_value();
    worker.join();
}
