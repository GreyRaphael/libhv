#include <hv/hv.hpp>

#include <atomic>
#include <chrono>
#include <future>
#include <iostream>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace {

constexpr int kClientCount = 4;
constexpr std::string_view kDelimiter = "\n";

hv::UnpackSetting line_unpack() {
    hv::UnpackSetting unpack;
    unpack.mode = hv::UnpackMode::Delimiter;
    unpack.delimiter = std::string(kDelimiter);
    return unpack;
}

std::string strip_line_delimiter(std::string_view packet) {
    if (!packet.empty() && packet.back() == '\n') {
        packet.remove_suffix(1);
    }
    return std::string(packet);
}

} // namespace

int main() {
#if !defined(SO_REUSEPORT)
    std::cout << "SO_REUSEPORT is not available on this platform.\n";
    return 0;
#else
    hv::TcpServer server;
    server.set_thread_num(2, hv::TcpServer::ThreadMode::ReusePort);
    server.set_unpack(line_unpack());
    server.on_connection = [](const hv::TcpConnection::Ptr& conn) {
        std::cout << "server accepted fd=" << conn->id()
                  << " on reuseport acceptor/worker thread " << std::this_thread::get_id() << '\n';
    };
    server.on_message = [](const hv::TcpConnection::Ptr& conn, std::string_view packet) {
        const std::string body = strip_line_delimiter(packet);
        std::cout << "server recv [" << body << "] on reuseport acceptor/worker thread "
                  << std::this_thread::get_id() << '\n';
        conn->send("echo:" + body + std::string(kDelimiter));
    };

    if (!server.start("127.0.0.1", 12403)) {
        std::cerr << "reuseport server listen failed\n";
        return 1;
    }

    std::promise<void> done;
    auto finished = done.get_future();
    std::atomic<int> responses {0};
    std::vector<std::unique_ptr<hv::TcpClient>> clients;
    clients.reserve(kClientCount);

    for (int i = 0; i < kClientCount; ++i) {
        auto client = std::make_unique<hv::TcpClient>();
        client->set_unpack(line_unpack());
        client->on_connection = [client = client.get(), i](const hv::TcpConnection::Ptr&) {
            client->send("client-" + std::to_string(i) + std::string(kDelimiter));
        };
        client->on_message = [&done, &responses](const hv::TcpConnection::Ptr&, std::string_view packet) {
            std::cout << "client recv [" << strip_line_delimiter(packet) << "]\n";
            if (responses.fetch_add(1) + 1 == kClientCount) {
                done.set_value();
            }
        };
        if (!client->connect("127.0.0.1", 12403)) {
            std::cerr << "client connect failed\n";
            for (auto& c : clients) {
                c->stop();
            }
            server.stop();
            return 1;
        }
        clients.push_back(std::move(client));
    }

    if (finished.wait_for(std::chrono::seconds(5)) != std::future_status::ready) {
        std::cerr << "reuseport example timeout\n";
        for (auto& client : clients) {
            client->stop();
        }
        server.stop();
        return 1;
    }

    for (auto& client : clients) {
        client->stop();
    }
    server.stop();
    return 0;
#endif
}
