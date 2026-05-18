#include <hv/hv.hpp>

#include <iostream>

int main() {
    hv::HttpClient client;

    auto get = client.GET("http://127.0.0.1:8080/ping");
    std::cout << "GET /ping => " << get.status << " " << get.reason << "\n";
    std::cout << get.body;

    auto post = client.POST("http://127.0.0.1:8080/echo", "hello http\n");
    std::cout << "POST /echo => " << post.status << " " << post.reason << "\n";
    std::cout << post.body;
    return 0;
}
