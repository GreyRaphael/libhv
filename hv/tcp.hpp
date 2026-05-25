#pragma once

#include "event_loop.hpp"
#include "unpack.hpp"

#include <any>
#include <array>
#include <atomic>
#include <deque>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

namespace hv {

class TcpConnection : public std::enable_shared_from_this<TcpConnection> {
public:
    using Ptr = std::shared_ptr<TcpConnection>;
    using MessageCallback = std::function<void(const Ptr&, std::string_view)>;
    using EventCallback = std::function<void(const Ptr&)>;

    TcpConnection(EventLoop& loop, socket_t fd)
        : loop_(loop), fd_(fd), id_(fd) {
        if (!set_nonblocking(fd_)) {
            throw std::system_error(socket_last_error(), std::system_category(), "set_nonblocking");
        }
        set_nodelay(fd_);
    }

    ~TcpConnection() { close(); }

    socket_t fd() const { return fd_.load(); }
    socket_t id() const { return id_; }
    EventLoop& loop() { return loop_; }
    bool connected() const { return connected_.load(); }

    void set_unpack(UnpackSetting setting) {
        unpacker_ = std::make_unique<Unpacker>(std::move(setting));
    }

    void set_context(std::any ctx) { context_ = std::move(ctx); }
    const std::any& context() const { return context_; }
    std::any& context() { return context_; }

    void start() {
        auto self = shared_from_this();
        connected_.store(true);
        const socket_t fd = fd_.load();
        loop_.add(fd, EventLoop::Channel{
            [weak = std::weak_ptr<TcpConnection>(self)](socket_t) {
                if (auto conn = weak.lock()) {
                    conn->handle_read();
                }
            },
            [weak = std::weak_ptr<TcpConnection>(self)](socket_t) {
                if (auto conn = weak.lock()) {
                    conn->handle_write();
                }
            },
            [weak = std::weak_ptr<TcpConnection>(self)](socket_t) {
                if (auto conn = weak.lock()) {
                    conn->connected_.store(false);
                    if (conn->on_close) {
                        conn->on_close(conn);
                    }
                }
            },
            true,
            false,
        });
        if (on_connect) {
            on_connect(self);
        }
    }

    void send(std::string data) {
        if (data.empty()) {
            return;
        }
        auto self = shared_from_this();
        loop_.post([self, data = std::move(data)]() mutable {
            if (!self->connected()) {
                return;
            }
            self->out_.push_back(std::move(data));
            self->loop_.modify(self->fd_.load(), true, true);
        });
    }

    void send(const void* data, size_t size) {
        send(std::string(static_cast<const char*>(data), size));
    }

    void close() {
        connected_.store(false);
        if (loop_.running() && !loop_.in_loop_thread()) {
            try {
                auto self = shared_from_this();
                loop_.post([self] { self->close_in_loop(); });
                return;
            } catch (const std::bad_weak_ptr&) {
            }
        }
        close_in_loop();
    }

    MessageCallback on_message;
    EventCallback on_connect;
    EventCallback on_close;

private:
    void handle_read() {
        const socket_t fd = fd_.load();
        if (fd == invalid_socket) {
            return;
        }
        std::array<char, 8192> buf {};
        while (true) {
            const int n = recv_socket(fd, buf.data(), static_cast<int>(buf.size()), 0);
            if (n > 0) {
                if (unpacker_) {
                    unpacker_->feed(buf.data(), static_cast<size_t>(n), [this](std::vector<uint8_t> packet) {
                        if (on_message) {
                            auto self = shared_from_this();
                            on_message(self, std::string_view(reinterpret_cast<const char*>(packet.data()), packet.size()));
                        }
                    });
                } else if (on_message) {
                    auto self = shared_from_this();
                    on_message(self, std::string_view(buf.data(), static_cast<size_t>(n)));
                }
                continue;
            }
            if (n == 0 || !would_block()) {
                close();
            }
            break;
        }
    }

    void handle_write() {
        const socket_t fd = fd_.load();
        if (fd == invalid_socket) {
            return;
        }
        while (!out_.empty()) {
            std::string& front = out_.front();
            if (front.empty()) {
                out_.pop_front();
                out_offset_ = 0;
                continue;
            }
            const char* ptr = front.data() + out_offset_;
            const size_t left = front.size() - out_offset_;
            const int n = send_socket(fd, ptr, static_cast<int>(left), 0);
            if (n > 0) {
                out_offset_ += static_cast<size_t>(n);
                if (out_offset_ == front.size()) {
                    out_.pop_front();
                    out_offset_ = 0;
                }
                continue;
            }
            if (!would_block()) {
                close();
            }
            return;
        }
        loop_.modify(fd_.load(), true, false);
    }

    void close_in_loop() {
        const socket_t old = fd_.exchange(invalid_socket);
        if (old == invalid_socket) {
            return;
        }
        connected_.store(false);
        loop_.remove(old, true);
    }

    EventLoop& loop_;
    std::atomic<socket_t> fd_ {invalid_socket};
    socket_t id_ = invalid_socket;
    std::atomic_bool connected_ {false};
    std::deque<std::string> out_;
    size_t out_offset_ = 0;
    std::unique_ptr<Unpacker> unpacker_;
    std::any context_;
};

class TcpServer {
public:
    enum class ThreadMode {
        OneAcceptorMultiWorkers,
        MultiAcceptors,
        ReusePort,
    };

    using ConnectionPtr = TcpConnection::Ptr;
    using ConnectionCallback = TcpConnection::EventCallback;
    using MessageCallback = TcpConnection::MessageCallback;

    TcpServer() = default;
    ~TcpServer() { stop(); }

    void set_thread_num(size_t threads, ThreadMode mode = ThreadMode::OneAcceptorMultiWorkers) {
        thread_num_ = std::max<size_t>(1, threads);
        thread_mode_ = mode;
    }

    ThreadMode thread_mode() const { return thread_mode_; }
    size_t thread_num() const { return thread_num_; }

    void set_unpack(UnpackSetting setting) { unpack_setting_ = std::move(setting); has_unpack_ = true; }

    bool start(const Endpoint& ep, int backlog = 128) {
        if (listen_fd_.load() != invalid_socket) {
            return false;
        }
        try {
            if (thread_mode_ == ThreadMode::ReusePort) {
                start_reuseport_acceptors(ep, backlog);
            } else {
                const socket_t listen_fd = make_tcp_listen_socket(ep, backlog);
                if (listen_fd == invalid_socket) {
                    return false;
                }
                listen_fd_.store(listen_fd);
                if (thread_mode_ == ThreadMode::OneAcceptorMultiWorkers) {
                    workers_.start(thread_num_);
                    start_acceptors(1, listen_fd, false);
                } else {
                    start_acceptors(thread_num_, listen_fd, false);
                }
            }
        } catch (...) {
            stop();
            return false;
        }
        return true;
    }

    bool start(std::string host, uint16_t port, int backlog = 128) {
        return start(endpoint(std::move(host), port), backlog);
    }

    bool start_unix(std::string path, int backlog = 128) {
        return start(unix_endpoint(std::move(path)), backlog);
    }

    void stop() {
        const socket_t listen_fd = listen_fd_.exchange(invalid_socket);
        if (listen_fd != invalid_socket) {
            for (auto& acceptor : acceptors_) {
                EventLoop* loop = &acceptor.thread->loop();
                const socket_t fd = acceptor.listen_fd;
                loop->post([loop, fd] {
                    loop->remove(fd, false);
                });
            }
        }

        std::vector<ConnectionPtr> conns;
        {
            std::lock_guard lock(connections_mutex_);
            for (auto& [fd, conn] : connections_) {
                (void)fd;
                conns.push_back(conn);
            }
            connections_.clear();
        }
        for (auto& conn : conns) {
            conn->close();
        }

        bool closed_shared_listen_fd = false;
        for (auto& acceptor : acceptors_) {
            acceptor.thread->stop();
            if (acceptor.owns_listen_fd && acceptor.listen_fd != invalid_socket) {
                close_socket(acceptor.listen_fd);
                if (acceptor.listen_fd == listen_fd) {
                    closed_shared_listen_fd = true;
                }
            }
        }
        acceptors_.clear();
        if (listen_fd != invalid_socket && !closed_shared_listen_fd) {
            close_socket(listen_fd);
        }
        workers_.stop();
    }

    size_t connection_count() const {
        std::lock_guard lock(connections_mutex_);
        return connections_.size();
    }

    void broadcast(std::string data) {
        std::lock_guard lock(connections_mutex_);
        for (auto& [fd, conn] : connections_) {
            (void)fd;
            conn->send(data);
        }
    }

    ConnectionCallback on_connection;
    MessageCallback on_message;
    ConnectionCallback on_close;

private:
    struct AcceptorContext {
        std::unique_ptr<EventLoopThread> thread;
        socket_t listen_fd = invalid_socket;
        bool owns_listen_fd = false;
    };

    void start_acceptors(size_t count, socket_t listen_fd, bool owns_listen_fd) {
        acceptors_.reserve(acceptors_.size() + count);
        for (size_t i = 0; i < count; ++i) {
            start_acceptor(listen_fd, owns_listen_fd);
        }
    }

    void start_acceptor(socket_t listen_fd, bool owns_listen_fd) {
        auto acceptor = std::make_unique<EventLoopThread>();
        acceptor->start();
        EventLoop* loop = &acceptor->loop();
        acceptors_.push_back(AcceptorContext{std::move(acceptor), listen_fd, owns_listen_fd});
        loop->post([this, loop, listen_fd] {
            if (listen_fd_.load() == invalid_socket) {
                return;
            }
            loop->add(listen_fd, EventLoop::Channel{
                [this, loop](socket_t fd) { handle_accept(fd, *loop); },
                {},
                {},
                true,
                false,
            });
        });
    }

    void start_reuseport_acceptors(const Endpoint& ep, int backlog) {
        if (ep.unix_domain || !supports_reuseport()) {
            throw std::runtime_error("SO_REUSEPORT is not supported for this endpoint");
        }
        acceptors_.reserve(thread_num_);
        for (size_t i = 0; i < thread_num_; ++i) {
            const socket_t listen_fd = make_tcp_listen_socket(ep, backlog, true);
            if (listen_fd == invalid_socket) {
                throw std::runtime_error("SO_REUSEPORT listen socket failed");
            }
            if (i == 0) {
                listen_fd_.store(listen_fd);
            }
            try {
                start_acceptor(listen_fd, true);
            } catch (...) {
                close_socket(listen_fd);
                throw;
            }
        }
    }

    EventLoop& connection_loop(EventLoop& acceptor_loop) {
        if (thread_mode_ == ThreadMode::MultiAcceptors || thread_mode_ == ThreadMode::ReusePort) {
            return acceptor_loop;
        }
        return workers_.next_loop();
    }

    void handle_accept(socket_t listen_fd, EventLoop& acceptor_loop) {
        while (true) {
            sockaddr_storage ss {};
            socklen_t len = sizeof(ss);
            socket_t client = accept_socket(listen_fd, reinterpret_cast<sockaddr*>(&ss), &len);
            if (client == invalid_socket) {
                return;
            }
            if (!set_nonblocking(client)) {
                close_socket(client);
                continue;
            }
            set_nodelay(client);
            EventLoop* loop = &connection_loop(acceptor_loop);
            loop->post([this, client, loop] {
                auto conn = std::make_shared<TcpConnection>(*loop, client);
                if (has_unpack_) {
                    conn->set_unpack(unpack_setting_);
                }
                conn->on_connect = on_connection;
                conn->on_message = on_message;
                conn->on_close = [this](const ConnectionPtr& c) {
                    {
                        std::lock_guard lock(connections_mutex_);
                        connections_.erase(c->id());
                    }
                    if (on_close) {
                        on_close(c);
                    }
                };
                {
                    std::lock_guard lock(connections_mutex_);
                    connections_[client] = conn;
                }
                conn->start();
            });
        }
    }

    size_t thread_num_ = 1;
    ThreadMode thread_mode_ = ThreadMode::OneAcceptorMultiWorkers;
    std::atomic<socket_t> listen_fd_ {invalid_socket};
    std::vector<AcceptorContext> acceptors_;
    EventLoopThreadPool workers_;
    bool has_unpack_ = false;
    UnpackSetting unpack_setting_;
    mutable std::mutex connections_mutex_;
    std::unordered_map<socket_t, ConnectionPtr> connections_;
};

class TcpClient {
public:
    using ConnectionPtr = TcpConnection::Ptr;

    TcpClient() = default;
    ~TcpClient() { stop(); }

    void set_unpack(UnpackSetting setting) { unpack_setting_ = std::move(setting); has_unpack_ = true; }

    bool connect(const Endpoint& ep) {
        if (!thread_.joinable()) {
            auto started = std::make_shared<std::promise<void>>();
            auto ready = started->get_future();
            thread_ = std::thread([this, started] {
                loop_.run([started] {
                    started->set_value();
                });
            });
            ready.wait();
        }

        socket_t fd = connect_socket_nonblocking(ep);
        if (fd == invalid_socket) {
            return false;
        }
        loop_.post([this, fd] {
            loop_.add(fd, EventLoop::Channel{
                {},
                [this, fd](socket_t) { finish_connect(fd); },
                {},
                false,
                true,
            });
        });
        return true;
    }

    bool connect(std::string host, uint16_t port) {
        return connect(endpoint(std::move(host), port));
    }

    bool connect_unix(std::string path) {
        return connect(unix_endpoint(std::move(path)));
    }

    void send(std::string data) {
        ConnectionPtr conn;
        {
            std::lock_guard lock(conn_mutex_);
            conn = conn_;
        }
        if (conn) {
            conn->send(std::move(data));
        }
    }

    void stop() {
        ConnectionPtr conn;
        {
            std::lock_guard lock(conn_mutex_);
            conn = std::move(conn_);
            conn_.reset();
        }
        if (conn) {
            conn->close();
        }
        loop_.stop();
        if (thread_.joinable() && std::this_thread::get_id() != thread_.get_id()) {
            thread_.join();
        }
    }

    TcpConnection::EventCallback on_connection;
    TcpConnection::MessageCallback on_message;
    TcpConnection::EventCallback on_close;

private:
    void finish_connect(socket_t fd) {
        loop_.remove(fd, false);
        if (!socket_connect_finished(fd)) {
            close_socket(fd);
            return;
        }
        auto conn = std::make_shared<TcpConnection>(loop_, fd);
        if (has_unpack_) {
            conn->set_unpack(unpack_setting_);
        }
        conn->on_connect = on_connection;
        conn->on_message = on_message;
        conn->on_close = on_close;
        {
            std::lock_guard lock(conn_mutex_);
            conn_ = conn;
        }
        conn->start();
    }

    EventLoop loop_;
    std::thread thread_;
    std::mutex conn_mutex_;
    ConnectionPtr conn_;
    bool has_unpack_ = false;
    UnpackSetting unpack_setting_;
};

} // namespace hv
