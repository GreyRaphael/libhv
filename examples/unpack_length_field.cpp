#include <hv/hv.hpp>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <future>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>

namespace {

constexpr int kExpectedResponses = 2;

std::string length_field_frame(std::string_view payload) {
    if (payload.size() > std::numeric_limits<uint32_t>::max()) {
        throw std::length_error("payload is too large for a 32-bit length field");
    }

    const uint32_t net_length = htonl(static_cast<uint32_t>(payload.size()));
    std::string frame(sizeof(net_length) + payload.size(), '\0');
    std::memcpy(frame.data(), &net_length, sizeof(net_length));
    std::memcpy(frame.data() + sizeof(net_length), payload.data(), payload.size());
    return frame;
}

hv::UnpackSetting length_field_unpack() {
    hv::UnpackSetting unpack;
    unpack.mode = hv::UnpackMode::LengthField;
    unpack.length_field_offset = 0;
    unpack.length_field_bytes = 4;
    unpack.length_field_big_endian = true;
    unpack.initial_bytes_to_strip = 4; // callbacks receive only the payload body
    return unpack;
}

} // namespace

int main() {
    hv::TcpServer server;
    server.set_thread_num(1);
    server.set_unpack(length_field_unpack());
    server.on_message = [](const hv::TcpConnection::Ptr& conn, std::string_view payload) {
        std::cout << "server recv length-field payload: [" << payload << "]\n";
        conn->send(length_field_frame("echo:" + std::string(payload)));
    };

    if (!server.start("127.0.0.1", 12353)) {
        std::cerr << "length-field unpack server listen failed\n";
        return 1;
    }

    std::promise<void> done;
    auto finished = done.get_future();
    std::atomic<int> responses {0};

    hv::TcpClient client;
    client.set_unpack(length_field_unpack());
    client.on_connection = [&client](const hv::TcpConnection::Ptr&) {
        // Two length-prefixed frames are sent in one write.
        client.send(length_field_frame("alpha") + length_field_frame("bravo"));
    };
    client.on_message = [&done, &responses](const hv::TcpConnection::Ptr&, std::string_view payload) {
        std::cout << "client recv length-field payload: [" << payload << "]\n";
        if (responses.fetch_add(1) + 1 == kExpectedResponses) {
            done.set_value();
        }
    };

    if (!client.connect("127.0.0.1", 12353)) {
        std::cerr << "length-field unpack client connect failed\n";
        server.stop();
        return 1;
    }

    if (finished.wait_for(std::chrono::seconds(5)) != std::future_status::ready) {
        std::cerr << "length-field unpack example timeout\n";
        client.stop();
        server.stop();
        return 1;
    }

    client.stop();
    server.stop();
    return 0;
}
