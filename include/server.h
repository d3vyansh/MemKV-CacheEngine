#pragma once

#include "cache.h"

namespace httplib { class Server; }

void configure_server(httplib::Server& server, Cache& cache);
void start_server(Cache &cache);
