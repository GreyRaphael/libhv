#include <hv/hv.hpp>

#include <chrono>
#include <iostream>
#include <thread>

int main() {
    hv::MqttServer server;
    server.set_thread_num(2);
    server.on_connect = [](const hv::TcpConnection::Ptr&, std::string_view client_id) {
        std::cout << "mqtt connected: " << client_id << "\n";
    };
    server.on_message = [&server](const hv::TcpConnection::Ptr& conn, const hv::MqttMessage& msg) {
        std::cout << "mqtt recv [" << msg.topic << "]: " << msg.payload << "\n";
        server.publish(conn, msg.topic, "echo: " + msg.payload);
    };

    if (!server.start("127.0.0.1", 1883)) {
        std::cerr << "mqtt listen failed\n";
        return 1;
    }

    std::cout << "mqtt server listening on 127.0.0.1:1883\n";
    std::this_thread::sleep_for(std::chrono::hours(24));
    return 0;
}
