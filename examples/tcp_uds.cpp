#include <hv/hv.hpp>

#include <chrono>
#include <future>
#include <iostream>
#include <thread>

int main() {
#if defined(HV_HAS_UNIX_DOMAIN_SOCKET)
#ifdef _WIN32
    const std::string path = "hv-example.sock";
#else
    const std::string path = "/tmp/hv-example.sock";
#endif

    hv::UnixDomainServer server;
    server.on_message = [](const hv::TcpConnection::Ptr& conn, std::string_view msg) {
        conn->send("uds echo: " + std::string(msg));
    };
    if (!server.start(path)) {
        std::cerr << "uds listen failed\n";
        return 1;
    }

    std::promise<void> done;
    auto finished = done.get_future();

    hv::UnixDomainClient client;
    client.on_connection = [&client](const hv::TcpConnection::Ptr&) {
        client.send("hello uds");
    };
    client.on_message = [&done](const hv::TcpConnection::Ptr&, std::string_view msg) {
        std::cout << msg << "\n";
        done.set_value();
    };
    if (!client.connect(path)) {
        std::cerr << "uds connect failed\n";
        return 1;
    }

    if (finished.wait_for(std::chrono::seconds(5)) != std::future_status::ready) {
        std::cerr << "uds response timeout\n";
        client.stop();
        server.stop();
        return 1;
    }
    client.stop();
    server.stop();
    return 0;
#else
    std::cout << "Unix domain sockets are not available on this platform.\n";
    return 0;
#endif
}
