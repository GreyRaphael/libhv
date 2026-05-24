#include <cctype>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <hv/hv.hpp>
#include <iostream>
#include <thread>

std::string int32_to_big_endian_string(int32_t value) {
    const uint32_t net_value = htonl(static_cast<uint32_t>(value));
    std::string result;
    result.resize(sizeof(net_value));
    std::memcpy(result.data(), &net_value, sizeof(net_value));
    return result;
}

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
        std::cout << "tcp client connected:, fd=" << conn->id() << '\n';
    };
    server.on_message = [](const hv::TcpConnection::Ptr& conn, std::string_view msg) {
        std::cout << "server recv " << msg.size() << " bytes, content=" << msg << '\n';
        std::string processed{msg.data() + 4, msg.size() - 4};
        for (char& c : processed) {
            c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
        }

        auto length_str = int32_to_big_endian_string(static_cast<int32_t>(processed.size() * 2));
        std::cout << "sever send " << processed.size() * 2 + length_str.size() << " bytes\n";

        conn->send(length_str);
        conn->send(processed);
        conn->send(processed);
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
