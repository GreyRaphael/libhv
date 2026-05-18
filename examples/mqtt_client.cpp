#include <hv/hv.hpp>

#include <chrono>
#include <future>
#include <iostream>

int main() {
    std::promise<void> done;
    auto finished = done.get_future();

    hv::MqttClient client;
    client.on_connect = [&client](bool ok) {
        std::cout << "mqtt connack: " << (ok ? "ok" : "failed") << "\n";
        if (ok) {
            client.subscribe("demo/echo");
            client.publish("demo/echo", "hello mqtt");
        }
    };
    client.on_message = [&done](const hv::MqttMessage& msg) {
        std::cout << "mqtt response [" << msg.topic << "]: " << msg.payload << "\n";
        done.set_value();
    };

    if (!client.connect("127.0.0.1", 1883, "hv-example-client")) {
        std::cerr << "mqtt connect failed\n";
        return 1;
    }

    if (finished.wait_for(std::chrono::seconds(5)) != std::future_status::ready) {
        std::cerr << "mqtt response timeout\n";
        client.disconnect();
        return 1;
    }
    client.disconnect();
    return 0;
}
