#include <hv/hv.hpp>

#include <chrono>
#include <iostream>
#include <thread>

int main() {
    hv::UnpackSetting unpack;
    unpack.mode = hv::UnpackMode::Delimiter;
    unpack.delimiter = "\n";

    hv::TcpServer server;
    server.set_thread_num(2);
    server.set_unpack(unpack);
    server.on_connection = [](const hv::TcpConnection::Ptr& conn) {
        std::cout << "tcp client connected: " << conn->id() << "\n";
    };
    server.on_message = [](const hv::TcpConnection::Ptr& conn, std::string_view msg) {
        std::cout << "tcp recv: " << msg;
        conn->send(std::string("echo: ") + std::string(msg));
    };
    server.on_close = [](const hv::TcpConnection::Ptr& conn) {
        std::cout << "tcp client closed: " << conn->id() << "\n";
    };

    if (!server.start("127.0.0.1", 12345)) {
        std::cerr << "tcp listen failed\n";
        return 1;
    }

    std::cout << "tcp server listening on 127.0.0.1:12345\n";
    std::this_thread::sleep_for(std::chrono::hours(24));
    return 0;
}
