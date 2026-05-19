#include <cctype>
#include <chrono>
#include <cstring>
#include <hv/hv.hpp>
#include <iostream>
#include <print>
#include <thread>

int main() {
    hv::UnpackSetting unpack;

    // 1. Delimiter mode
    // unpack.mode = hv::UnpackMode::Delimiter;
    // unpack.delimiter = ";:";

    // 2. FixedLength mode
    // unpack.mode = hv::UnpackMode::FixedLength;
    // unpack.fixed_length = 3;

    // 3. LengthField mode (e.g. 4 bytes length + body)
    unpack.mode = hv::UnpackMode::LengthField;
    unpack.length_field_offset = 0;
    unpack.length_field_bytes = 4;
    unpack.length_field_big_endian = true;

    hv::TcpServer server;
    server.set_thread_num(2);
    server.set_unpack(unpack);
    server.on_connection = [](const hv::TcpConnection::Ptr& conn) {
        std::println("tcp client connected:, fd={}", conn->id());
    };
    server.on_message = [](const hv::TcpConnection::Ptr& conn, std::string_view msg) {
        std::println("server recv {} bytes, content={}", msg.size(), msg);
        std::string processed{msg.data() + 4, msg.size() - 4};
        for (char& c : processed) {
            c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
        }
        std::string packet;
        int32_t net_size = htonl(processed.size() * 2);
        packet.resize(4 + processed.size() * 2);

        memcpy(packet.data(), &net_size, 4);
        memcpy(packet.data() + 4, processed.data(), processed.size());
        memcpy(packet.data() + 4 + processed.size(), processed.data(), processed.size());
        std::println("sever send {} bytes", packet.size());
        conn->send(packet);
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
