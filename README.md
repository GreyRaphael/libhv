# hv

`hv` is now a compact C++20 header-only networking library.

Use it with a single include:

```cpp
#include <hv/hv.hpp>
```

The implementation is split by feature under `hv/`:

- `event_loop.hpp`: cross-platform `select` based event loop, one loop per thread
- `tcp.hpp`: TCP client/server, async send, optional unpacking
- `udp.hpp`: UDP client/server
- `http.hpp`: HTTP client/server without TLS
- `websocket.hpp`: WebSocket client/server without TLS
- `mqtt.hpp`: MQTT 3.1.1 client/server basics without TLS
- `unpack.hpp`: FixedLength, Delimiter, and LengthField unpacking
- `uds.hpp`: Unix domain socket helpers on Unix-like platforms

SSL/TLS, C APIs, platform-specific reactor backends, and legacy protocol helpers were removed.

## Build

```bash
cmake -S . -B build -DBUILD_EXAMPLES=ON
cmake --build build
```

Or consume it as a CMake interface target:

```cmake
add_subdirectory(libhv)
target_link_libraries(your_target PRIVATE hv::hv)
```

On Windows the target links `ws2_32`; on Unix-like systems it links `pthread`.

## TCP Example

```cpp
#include <hv/hv.hpp>

int main() {
    hv::TcpServer server;
    server.set_thread_num(4);
    server.on_message = [](const hv::TcpConnection::Ptr& conn, std::string_view msg) {
        conn->send(std::string(msg));
    };
    server.start("0.0.0.0", 12345);
    std::this_thread::sleep_for(std::chrono::hours(24));
}
```
