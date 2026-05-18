# hv

`hv` 现在是一个精简的 C++20 header-only 网络库。

使用时只需要：

```cpp
#include <hv/hv.hpp>
```

代码按功能拆分在 `hv/` 目录下：

- `event_loop.hpp`：基于 `select` 的跨平台事件循环，保持 one loop per thread
- `tcp.hpp`：TCP client/server，异步发送，支持可选 unpack
- `udp.hpp`：UDP client/server
- `http.hpp`：无 TLS 的 HTTP client/server
- `websocket.hpp`：无 TLS 的 WebSocket client/server
- `mqtt.hpp`：无 TLS 的 MQTT 3.1.1 client/server 基础能力
- `unpack.hpp`：FixedLength、Delimiter、LengthField 三种内置拆包模式
- `uds.hpp`：Unix-like 平台的 Unix domain socket 辅助接口

已移除 SSL/TLS、C API、旧 reactor 后端、旧示例和不再需要的协议工具代码。

## 构建

```bash
cmake -S . -B build -DBUILD_EXAMPLES=ON
cmake --build build
```

作为 CMake 子项目使用：

```cmake
add_subdirectory(libhv)
target_link_libraries(your_target PRIVATE hv::hv)
```

Windows 下会自动链接 `ws2_32`；Unix-like 平台会链接 `pthread`。

## TCP 示例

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
