#include <hv/hv.hpp>

#include <chrono>
#include <iostream>
#include <thread>

int main() {
    hv::WebSocketServer server;
    server.set_thread_num(2);
    server.on_open = [](const hv::TcpConnection::Ptr& conn) {
        std::cout << "websocket opened: " << conn->id() << "\n";
    };
    server.on_message = [](const hv::TcpConnection::Ptr& conn, const hv::WebSocketMessage& msg) {
        std::cout << "websocket recv: " << msg.payload << "\n";
        hv::WebSocketServer::send_text(conn, "echo: " + msg.payload);
    };

    if (!server.start("127.0.0.1", 8081)) {
        std::cerr << "websocket listen failed\n";
        return 1;
    }

    std::cout << "websocket server listening on ws://127.0.0.1:8081/\n";
    std::this_thread::sleep_for(std::chrono::hours(24));
    return 0;
}
