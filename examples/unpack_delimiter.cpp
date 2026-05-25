#include <hv/hv.hpp>

#include <atomic>
#include <chrono>
#include <future>
#include <iostream>
#include <string>
#include <string_view>

namespace {

constexpr std::string_view kDelimiter = "\r\n";
constexpr int kExpectedResponses = 2;

std::string strip_delimiter(std::string_view packet) {
    if (packet.size() >= kDelimiter.size() &&
        packet.substr(packet.size() - kDelimiter.size()) == kDelimiter) {
        packet.remove_suffix(kDelimiter.size());
    }
    return std::string(packet);
}

hv::UnpackSetting delimiter_unpack() {
    hv::UnpackSetting unpack;
    unpack.mode = hv::UnpackMode::Delimiter;
    unpack.delimiter = std::string(kDelimiter);
    return unpack;
}

} // namespace

int main() {
    hv::TcpServer server;
    server.set_thread_num(1);
    server.set_unpack(delimiter_unpack());
    server.on_message = [](const hv::TcpConnection::Ptr& conn, std::string_view packet) {
        const std::string body = strip_delimiter(packet);
        std::cout << "server recv delimiter packet: [" << body << "]\n";
        conn->send("echo:" + body + std::string(kDelimiter));
    };

    if (!server.start("127.0.0.1", 12351)) {
        std::cerr << "delimiter unpack server listen failed\n";
        return 1;
    }

    std::promise<void> done;
    auto finished = done.get_future();
    std::atomic<int> responses {0};

    hv::TcpClient client;
    client.set_unpack(delimiter_unpack());
    client.on_connection = [&client](const hv::TcpConnection::Ptr&) {
        // Two frames are sent in one write to demonstrate delimiter-based unpacking.
        client.send("alpha\r\nbravo\r\n");
    };
    client.on_message = [&done, &responses](const hv::TcpConnection::Ptr&, std::string_view packet) {
        std::cout << "client recv delimiter packet: [" << strip_delimiter(packet) << "]\n";
        if (responses.fetch_add(1) + 1 == kExpectedResponses) {
            done.set_value();
        }
    };

    if (!client.connect("127.0.0.1", 12351)) {
        std::cerr << "delimiter unpack client connect failed\n";
        server.stop();
        return 1;
    }

    if (finished.wait_for(std::chrono::seconds(5)) != std::future_status::ready) {
        std::cerr << "delimiter unpack example timeout\n";
        client.stop();
        server.stop();
        return 1;
    }

    client.stop();
    server.stop();
    return 0;
}
