#include <hv/hv.hpp>
#include <iostream>

int main() {
    hv::UnpackSetting unpack;
    unpack.mode = hv::UnpackMode::Delimiter;
    unpack.delimiter = "\n";

    hv::TcpClient client;
    client.set_unpack(unpack);
    client.on_connection = [](const hv::TcpConnection::Ptr& conn) {
        std::cout << "connected to server, fd=" << conn->fd() << "\n";
    };
    client.on_message = [](const hv::TcpConnection::Ptr&, std::string_view msg) {
        std::cout << "tcp response: " << msg;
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
            // Append delimiter for Delimiter mode
            client.send(line);
        }
    }

    client.stop();
    return 0;
}
