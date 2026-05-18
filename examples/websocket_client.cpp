#include <hv/hv.hpp>

#include <chrono>
#include <future>
#include <iostream>

int main() {
    std::promise<void> done;
    auto finished = done.get_future();

    hv::WebSocketClient client;
    client.on_open = [&client] {
        client.send_text("hello websocket");
    };
    client.on_message = [&done](const hv::WebSocketMessage& msg) {
        std::cout << "websocket response: " << msg.payload << "\n";
        done.set_value();
    };

    if (!client.connect("127.0.0.1", 8081, "/")) {
        std::cerr << "websocket connect failed\n";
        return 1;
    }

    if (finished.wait_for(std::chrono::seconds(5)) != std::future_status::ready) {
        std::cerr << "websocket response timeout\n";
        client.close();
        return 1;
    }
    client.close();
    return 0;
}
