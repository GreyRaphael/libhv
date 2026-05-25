#include <hv/hv.hpp>

#include <cstdint>
#include <cstring>
#include <iostream>
#include <limits>

int main() {
    hv::UnpackSetting unpack;
    // unpack.mode = hv::UnpackMode::Delimiter;
    // unpack.delimiter = ";:";

    // unpack.mode = hv::UnpackMode::FixedLength;
    // unpack.fixed_length = 3;

    unpack.mode = hv::UnpackMode::LengthField;
    unpack.length_field_offset = 0;
    unpack.length_field_bytes = 4;
    unpack.length_field_big_endian = true;
    unpack.initial_bytes_to_strip = 4;

    hv::TcpClient client;
    client.set_unpack(unpack);
    client.on_connection = [](const hv::TcpConnection::Ptr& conn) {
        std::cout << "connected to server, fd = " << conn->fd() << '\n';
    };
    client.on_message = [](const hv::TcpConnection::Ptr&, std::string_view msg) {
        std::cout << "client recv " << msg.size() << " bytes, content = " << msg << '\n';
    };
    client.on_close = [](const hv::TcpConnection::Ptr&) {
        std::cout << "connection closed\n";
    };

    if (!client.connect("127.0.0.1", 12345)) {
        std::cerr << "tcp connect failed\n";
        return 1;
    }

    std::cout << "Enter message to send (type 'exit' to quit):\n";
    std::string line;
    while (std::getline(std::cin, line)) {
        if (line == "exit") {
            break;
        }
        if (!line.empty()) {
            if (line.size() > std::numeric_limits<uint32_t>::max()) {
                std::cerr << "message too large\n";
                continue;
            }

            const uint32_t net_size = htonl(static_cast<uint32_t>(line.size()));
            std::string packet;
            packet.resize(sizeof(net_size) + line.size());
            std::memcpy(packet.data(), &net_size, sizeof(net_size));
            std::memcpy(packet.data() + sizeof(net_size), line.data(), line.size());

            client.send(packet);
        }
    }

    client.stop();
    return 0;
}
