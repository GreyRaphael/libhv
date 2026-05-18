#include <hv/hv.hpp>

#include <chrono>
#include <iostream>
#include <thread>

int main() {
    hv::UnpackSetting setting;
    setting.mode = hv::UnpackMode::Delimiter;
    setting.delimiter = "\n";

    hv::TcpServer server;
    server.set_thread_num(1);
    server.set_unpack(setting);
    server.on_message = [](const hv::TcpConnection::Ptr& conn, std::string_view msg) {
        conn->send(std::string(msg));
    };

    if (!server.start("127.0.0.1", 12345)) {
        std::cerr << "listen failed\n";
        return 1;
    }

    std::cout << "echo server listening on 127.0.0.1:12345\n";
    std::this_thread::sleep_for(std::chrono::seconds(2));
    server.stop();
    return 0;
}
