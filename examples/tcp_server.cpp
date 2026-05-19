#include <cctype>
#include <chrono>
#include <cstring>
#include <hv/hv.hpp>
#include <iostream>
#include <print>
#include <thread>

std::string int32_to_big_endian_string(int32_t value) {
    // 1. 如果当前系统是小端序(Little Endian)，则翻转字节使其变成大端序
    if constexpr (std::endian::native == std::endian::little) {
        value = std::byteswap(value);
    }

    // 2. 此时 value 已经在内存中是大端序了，直接将其字节拷贝到 string 中
    std::string result;
    result.resize(sizeof(int32_t));

    // 使用 std::memcpy 安全地规避严格别名规则(Strict Aliasing Rule)
    std::memcpy(result.data(), &value, sizeof(int32_t));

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
        std::println("tcp client connected:, fd={}", conn->id());
    };
    server.on_message = [](const hv::TcpConnection::Ptr& conn, std::string_view msg) {
        std::println("server recv {} bytes, content={}", msg.size(), msg);
        std::string processed{msg.data() + 4, msg.size() - 4};
        for (char& c : processed) {
            c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
        }

        auto length_str = int32_to_big_endian_string(processed.size() * 2);
        std::println("sever send {} bytes", processed.size() * 2 + length_str.size());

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
