#include <hv/hv.hpp>

#include <chrono>
#include <iostream>
#include <thread>

int main() {
    hv::HttpServer server;
    server.set_thread_num(2);
    server.GET("/ping", [](const hv::HttpRequest&) {
        return hv::HttpResponse::text("pong\n");
    });
    server.POST("/echo", [](const hv::HttpRequest& req) {
        return hv::HttpResponse::text(req.body);
    });

    if (!server.start("127.0.0.1", 8080)) {
        std::cerr << "http listen failed\n";
        return 1;
    }

    std::cout << "http server listening on http://127.0.0.1:8080\n";
    std::this_thread::sleep_for(std::chrono::hours(24));
    return 0;
}
