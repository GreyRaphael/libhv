#pragma once

#include "event_loop.hpp"

#include <array>
#include <chrono>
#include <functional>
#include <future>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>

namespace hv {

struct UdpPacket {
    std::string data;
    sockaddr_storage peer {};
    socklen_t peer_len = 0;
};

class UdpServer {
public:
    using MessageCallback = std::function<void(const UdpPacket&)>;

    UdpServer() = default;
    ~UdpServer() { stop(); }

    bool start(const Endpoint& ep) {
        fd_ = make_udp_socket(ep);
        if (fd_ == invalid_socket) {
            return false;
        }
        auto started = std::make_shared<std::promise<void>>();
        auto ready = started->get_future();
        thread_ = std::thread([this, started] {
            loop_.run([started] {
                started->set_value();
            });
        });
        ready.wait();
        loop_.post([this] {
            loop_.add(fd_, EventLoop::Channel{
                [this](socket_t) { handle_read(); },
                {},
                {},
                true,
                false,
            });
        });
        return true;
    }

    bool start(std::string host, uint16_t port) {
        return start(endpoint(std::move(host), port));
    }

    void send_to(const void* data, size_t size, const sockaddr* peer, socklen_t peer_len) {
        std::lock_guard lock(fd_mutex_);
        if (fd_ == invalid_socket) {
            return;
        }
        sendto_socket(fd_, static_cast<const char*>(data), static_cast<int>(size), 0, peer, peer_len);
    }

    void send_to(std::string_view data, const UdpPacket& packet) {
        send_to(data.data(), data.size(), reinterpret_cast<const sockaddr*>(&packet.peer), packet.peer_len);
    }

    void stop() {
        if (current_fd() != invalid_socket) {
            loop_.post([this] {
                close_in_loop();
            });
        }
        loop_.stop();
        if (thread_.joinable() && std::this_thread::get_id() != thread_.get_id()) {
            thread_.join();
        }
    }

    MessageCallback on_message;

private:
    void handle_read() {
        while (true) {
            std::array<char, 65536> buf {};
            UdpPacket packet;
            packet.peer_len = sizeof(packet.peer);
            const int n = recvfrom_socket(fd_, buf.data(), static_cast<int>(buf.size()), 0,
                                          reinterpret_cast<sockaddr*>(&packet.peer), &packet.peer_len);
            if (n >= 0) {
                packet.data.assign(buf.data(), static_cast<size_t>(n));
                if (on_message) {
                    on_message(packet);
                }
                continue;
            }
            if (!would_block()) {
                close_in_loop();
                loop_.stop();
            }
            break;
        }
    }

    socket_t current_fd() const {
        std::lock_guard lock(fd_mutex_);
        return fd_;
    }

    void close_in_loop() {
        std::lock_guard lock(fd_mutex_);
        if (fd_ == invalid_socket) {
            return;
        }
        loop_.remove(fd_, true);
        fd_ = invalid_socket;
    }

    EventLoop loop_;
    std::thread thread_;
    mutable std::mutex fd_mutex_;
    socket_t fd_ = invalid_socket;
};

class UdpClient {
public:
    UdpClient() { ensure_socket_runtime(); }
    ~UdpClient() { close(); }

    bool open(int family = AF_INET) {
        close();
        fd_ = create_socket(family, SOCK_DGRAM, 0);
        family_ = fd_ != invalid_socket ? family : AF_UNSPEC;
        return fd_ != invalid_socket;
    }

    bool send_to(std::string_view host, uint16_t port, std::string_view data) {
        addrinfo hints {};
        hints.ai_family = AF_UNSPEC;
        hints.ai_socktype = SOCK_DGRAM;
        addrinfo* result = nullptr;
        const std::string service = std::to_string(port);
        const std::string host_copy(host);
        if (getaddrinfo(host_copy.c_str(), service.c_str(), &hints, &result) != 0) {
            return false;
        }
        bool ok = false;
        for (addrinfo* ai = result; ai; ai = ai->ai_next) {
            if ((fd_ == invalid_socket || family_ != ai->ai_family) && !open(ai->ai_family)) {
                continue;
            }
            if (sendto_socket(fd_, data.data(), static_cast<int>(data.size()), 0, ai->ai_addr, static_cast<socklen_t>(ai->ai_addrlen)) >= 0) {
                ok = true;
                break;
            }
        }
        freeaddrinfo(result);
        return ok;
    }

    std::optional<UdpPacket> recv_from(std::chrono::milliseconds timeout = std::chrono::seconds(5)) {
        if (fd_ == invalid_socket && !open()) {
            return std::nullopt;
        }

        fd_set rfds;
        FD_ZERO(&rfds);
        FD_SET(fd_, &rfds);
        timeval tv {};
        tv.tv_sec = static_cast<long>(timeout.count() / 1000);
        tv.tv_usec = static_cast<long>((timeout.count() % 1000) * 1000);
        int ready = 0;
        do {
            ready = ::select(static_cast<int>(fd_ + 1), &rfds, nullptr, nullptr, &tv);
        } while (ready < 0 && interrupted());
        if (ready <= 0) {
            return std::nullopt;
        }

        std::array<char, 65536> buf {};
        UdpPacket packet;
        packet.peer_len = sizeof(packet.peer);
        const int n = recvfrom_socket(fd_, buf.data(), static_cast<int>(buf.size()), 0,
                                      reinterpret_cast<sockaddr*>(&packet.peer), &packet.peer_len);
        if (n < 0) {
            return std::nullopt;
        }
        packet.data.assign(buf.data(), static_cast<size_t>(n));
        return packet;
    }

    void close() {
        if (fd_ != invalid_socket) {
            close_socket(fd_);
            fd_ = invalid_socket;
            family_ = AF_UNSPEC;
        }
    }

private:
    socket_t fd_ = invalid_socket;
    int family_ = AF_UNSPEC;
};

} // namespace hv
