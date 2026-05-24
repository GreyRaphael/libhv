#include <hv/hv.hpp>
#include <iostream>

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
            int32_t net_size = htonl(line.size());
            std::string packet;
            packet.resize(4 + line.size());  // 分配 4 字节 Header + Body 长度

            // 将 4 字节的大端序长度拷贝进 packet 的前 4 字节
            memcpy(packet.data(), &net_size, 4);
            // 将 Body 拷贝进后面的空间
            memcpy(packet.data() + 4, line.data(), line.size());

            // 💡 只进行一次 send，保证数据的绝对连续性和内存安全
            client.send(packet);
        }
    }

    client.stop();
    return 0;
}
