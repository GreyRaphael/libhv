#include <hv/hv.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cctype>
#include <future>
#include <iostream>
#include <string>
#include <string_view>

namespace {

constexpr size_t kFrameSize = 8;
constexpr int kExpectedResponses = 2;

std::string fixed_frame(std::string_view payload) {
    std::string frame(payload.substr(0, kFrameSize));
    frame.resize(kFrameSize, ' ');
    return frame;
}

std::string trim_right(std::string_view value) {
    while (!value.empty() && value.back() == ' ') {
        value.remove_suffix(1);
    }
    return std::string(value);
}

std::string uppercase_fixed_frame(std::string_view packet) {
    std::string out(packet);
    std::transform(out.begin(), out.end(), out.begin(), [](unsigned char ch) {
        return static_cast<char>(std::toupper(ch));
    });
    return out;
}

hv::UnpackSetting fixed_length_unpack() {
    hv::UnpackSetting unpack;
    unpack.mode = hv::UnpackMode::FixedLength;
    unpack.fixed_length = kFrameSize;
    return unpack;
}

} // namespace

int main() {
    hv::TcpServer server;
    server.set_thread_num(1);
    server.set_unpack(fixed_length_unpack());
    server.on_message = [](const hv::TcpConnection::Ptr& conn, std::string_view packet) {
        std::cout << "server recv fixed-length packet: [" << trim_right(packet) << "]\n";
        conn->send(uppercase_fixed_frame(packet));
    };

    if (!server.start("127.0.0.1", 12352)) {
        std::cerr << "fixed-length unpack server listen failed\n";
        return 1;
    }

    std::promise<void> done;
    auto finished = done.get_future();
    std::atomic<int> responses {0};

    hv::TcpClient client;
    client.set_unpack(fixed_length_unpack());
    client.on_connection = [&client](const hv::TcpConnection::Ptr&) {
        // Two 8-byte frames are sent in one write.
        client.send(fixed_frame("alpha") + fixed_frame("bravo"));
    };
    client.on_message = [&done, &responses](const hv::TcpConnection::Ptr&, std::string_view packet) {
        std::cout << "client recv fixed-length packet: [" << trim_right(packet) << "]\n";
        if (responses.fetch_add(1) + 1 == kExpectedResponses) {
            done.set_value();
        }
    };

    if (!client.connect("127.0.0.1", 12352)) {
        std::cerr << "fixed-length unpack client connect failed\n";
        server.stop();
        return 1;
    }

    if (finished.wait_for(std::chrono::seconds(5)) != std::future_status::ready) {
        std::cerr << "fixed-length unpack example timeout\n";
        client.stop();
        server.stop();
        return 1;
    }

    client.stop();
    server.stop();
    return 0;
}
