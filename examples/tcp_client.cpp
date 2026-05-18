#include <hv/hv.hpp>

#include <chrono>
#include <future>
#include <iostream>

int main() {
    std::promise<void> done;
    auto finished = done.get_future();

    hv::TcpClient client;
    client.on_connection = [&client](const hv::TcpConnection::Ptr&) {
        client.send("hello tcp\n");
    };
    client.on_message = [&done](const hv::TcpConnection::Ptr&, std::string_view msg) {
        std::cout << "tcp response: " << msg;
        done.set_value();
    };

    if (!client.connect("127.0.0.1", 12345)) {
        std::cerr << "tcp connect failed\n";
        return 1;
    }

    if (finished.wait_for(std::chrono::seconds(5)) != std::future_status::ready) {
        std::cerr << "tcp response timeout\n";
        client.stop();
        return 1;
    }
    client.stop();
    return 0;
}
