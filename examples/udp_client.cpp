#include <hv/hv.hpp>

#include <chrono>
#include <iostream>

int main() {
    hv::UdpClient client;
    if (!client.send_to("127.0.0.1", 12346, "hello udp")) {
        std::cerr << "udp send failed\n";
        return 1;
    }

    auto packet = client.recv_from(std::chrono::seconds(5));
    if (!packet) {
        std::cerr << "udp response timeout\n";
        return 1;
    }

    std::cout << "udp response: " << packet->data << "\n";
    return 0;
}
