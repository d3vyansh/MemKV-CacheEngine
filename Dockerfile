FROM ubuntu:24.04 AS build
RUN apt-get update && apt-get install -y --no-install-recommends cmake g++ make
WORKDIR /src
COPY CMakeLists.txt ./
COPY include/ include/
COPY src/ src/
COPY third-party/ third-party/
RUN cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=OFF \
    && cmake --build build --target cache_server --parallel 2

FROM ubuntu:24.04
RUN mkdir /data && chown 10001:10001 /data
COPY --from=build /src/build/cache_server /usr/local/bin/cache_server
WORKDIR /data
USER 10001:10001
EXPOSE 8080
CMD ["/usr/local/bin/cache_server"]
