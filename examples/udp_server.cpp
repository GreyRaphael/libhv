#include <hv/hv.hpp>

#include <chrono>
#include <iostream>
#include <thread>

int main() {
    hv::UdpServer server;
    server.on_message = [&server](const hv::UdpPacket& packet) {
        std::cout << "udp recv: " << packet.data << "\n";
        server.send_to("echo: " + packet.data, packet);
    };

    if (!server.start("127.0.0.1", 12346)) {
        std::cerr << "udp bind failed\n";
        return 1;
    }

    std::cout << "udp server listening on 127.0.0.1:12346\n";
    std::this_thread::sleep_for(std::chrono::hours(24));
    return 0;
}
