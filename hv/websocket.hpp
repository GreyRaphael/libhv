#pragma once

#include "crypto.hpp"
#include "tcp.hpp"

#include <algorithm>
#include <array>
#include <cctype>
#include <cstdint>
#include <functional>
#include <map>
#include <random>
#include <sstream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace hv {

namespace detail {
inline std::string ws_lower(std::string s) {
    std::transform(s.begin(), s.end(), s.begin(), [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    return s;
}

inline bool header_contains_token(std::string value, std::string token) {
    value = ws_lower(std::move(value));
    token = ws_lower(std::move(token));
    size_t pos = 0;
    while (pos <= value.size()) {
        const size_t comma = value.find(',', pos);
        auto part = value.substr(pos, comma == std::string::npos ? std::string::npos : comma - pos);
        while (!part.empty() && (part.front() == ' ' || part.front() == '\t')) {
            part.erase(part.begin());
        }
        while (!part.empty() && (part.back() == ' ' || part.back() == '\t')) {
            part.pop_back();
        }
        if (part == token) {
            return true;
        }
        if (comma == std::string::npos) {
            return false;
        }
        pos = comma + 1;
    }
    return false;
}
} // namespace detail

enum class WebSocketOp : uint8_t {
    Continuation = 0x0,
    Text = 0x1,
    Binary = 0x2,
    Close = 0x8,
    Ping = 0x9,
    Pong = 0xA,
};

struct WebSocketMessage {
    WebSocketOp opcode = WebSocketOp::Text;
    std::string payload;
};

class WebSocketFrameParser {
public:
    using Callback = std::function<void(WebSocketMessage)>;

    void feed(std::string_view data, const Callback& cb) {
        buffer_.append(data);
        while (buffer_.size() >= 2) {
            const uint8_t b0 = static_cast<uint8_t>(buffer_[0]);
            const uint8_t b1 = static_cast<uint8_t>(buffer_[1]);
            const bool masked = (b1 & 0x80) != 0;
            uint64_t len = b1 & 0x7f;
            size_t pos = 2;
            if (len == 126) {
                if (buffer_.size() < 4) {
                    return;
                }
                len = (uint8_t(buffer_[2]) << 8) | uint8_t(buffer_[3]);
                pos = 4;
            } else if (len == 127) {
                if (buffer_.size() < 10) {
                    return;
                }
                len = 0;
                for (int i = 0; i < 8; ++i) {
                    len = (len << 8) | uint8_t(buffer_[2 + i]);
                }
                pos = 10;
            }
            std::array<uint8_t, 4> mask {};
            if (masked) {
                if (buffer_.size() < pos + 4) {
                    return;
                }
                for (int i = 0; i < 4; ++i) {
                    mask[i] = static_cast<uint8_t>(buffer_[pos + i]);
                }
                pos += 4;
            }
            if (buffer_.size() < pos + len) {
                return;
            }
            std::string payload = buffer_.substr(pos, static_cast<size_t>(len));
            if (masked) {
                for (size_t i = 0; i < payload.size(); ++i) {
                    payload[i] = static_cast<char>(uint8_t(payload[i]) ^ mask[i % 4]);
                }
            }
            buffer_.erase(0, pos + static_cast<size_t>(len));
            cb(WebSocketMessage{static_cast<WebSocketOp>(b0 & 0x0f), std::move(payload)});
        }
    }

private:
    std::string buffer_;
};

inline std::string websocket_frame(std::string_view payload, WebSocketOp op = WebSocketOp::Text, bool mask_payload = false) {
    std::string out;
    out.push_back(static_cast<char>(0x80 | static_cast<uint8_t>(op)));
    const size_t len = payload.size();
    const uint8_t mask_bit = mask_payload ? 0x80 : 0;
    if (len < 126) {
        out.push_back(static_cast<char>(mask_bit | static_cast<uint8_t>(len)));
    } else if (len <= 0xffff) {
        out.push_back(static_cast<char>(mask_bit | 126));
        out.push_back(static_cast<char>((len >> 8) & 0xff));
        out.push_back(static_cast<char>(len & 0xff));
    } else {
        out.push_back(static_cast<char>(mask_bit | 127));
        for (int i = 7; i >= 0; --i) {
            out.push_back(static_cast<char>((static_cast<uint64_t>(len) >> (i * 8)) & 0xff));
        }
    }
    std::array<uint8_t, 4> mask {};
    if (mask_payload) {
        std::random_device rd;
        for (auto& b : mask) {
            b = static_cast<uint8_t>(rd());
            out.push_back(static_cast<char>(b));
        }
        for (size_t i = 0; i < payload.size(); ++i) {
            out.push_back(static_cast<char>(uint8_t(payload[i]) ^ mask[i % 4]));
        }
    } else {
        out.append(payload);
    }
    return out;
}

class WebSocketServer {
public:
    using ConnectionPtr = TcpConnection::Ptr;
    using OpenCallback = std::function<void(const ConnectionPtr&)>;
    using MessageCallback = std::function<void(const ConnectionPtr&, const WebSocketMessage&)>;

    WebSocketServer() {
        server_.on_message = [this](const ConnectionPtr& conn, std::string_view data) { on_tcp_message(conn, data); };
        server_.on_close = [this](const ConnectionPtr& conn) {
            std::lock_guard lock(mutex_);
            states_.erase(conn->id());
        };
    }

    void set_thread_num(size_t threads, TcpServer::ThreadMode mode = TcpServer::ThreadMode::OneAcceptorMultiWorkers) {
        server_.set_thread_num(threads, mode);
    }
    bool start(std::string host, uint16_t port) { return server_.start(std::move(host), port); }
    bool start_unix(std::string path) { return server_.start_unix(std::move(path)); }
    void stop() { server_.stop(); }

    static void send_text(const ConnectionPtr& conn, std::string_view text) {
        conn->send(websocket_frame(text, WebSocketOp::Text, false));
    }

    static void send_binary(const ConnectionPtr& conn, std::string_view bytes) {
        conn->send(websocket_frame(bytes, WebSocketOp::Binary, false));
    }

    OpenCallback on_open;
    MessageCallback on_message;

private:
    struct State {
        bool handshaked = false;
        std::string http_buffer;
        WebSocketFrameParser parser;
    };

    struct ParsedFrames {
        std::vector<WebSocketMessage> messages;
        std::vector<std::string> pongs;
        bool close = false;
    };

    void on_tcp_message(const ConnectionPtr& conn, std::string_view data) {
        std::string handshake_response;
        bool call_open = false;
        bool close_conn = false;
        ParsedFrames parsed;
        {
            std::lock_guard lock(mutex_);
            auto& state = states_[conn->id()];
            if (!state.handshaked) {
                state.http_buffer.append(data);
                const auto end = state.http_buffer.find("\r\n\r\n");
                if (end == std::string::npos) {
                    return;
                }
                const std::string head = state.http_buffer.substr(0, end);
                std::istringstream hs(head);
                std::string line;
                std::string method;
                std::string target;
                std::string version;
                hs >> method >> target >> version;
                std::map<std::string, std::string> headers;
                std::getline(hs, line);
                while (std::getline(hs, line)) {
                    if (!line.empty() && line.back() == '\r') {
                        line.pop_back();
                    }
                    auto colon = line.find(':');
                    if (colon == std::string::npos) {
                        continue;
                    }
                    auto name = detail::ws_lower(line.substr(0, colon));
                    auto value = line.substr(colon + 1);
                    while (!value.empty() && (value.front() == ' ' || value.front() == '\t')) {
                        value.erase(value.begin());
                    }
                    headers[std::move(name)] = std::move(value);
                }
                const auto key_it = headers.find("sec-websocket-key");
                const bool valid = method == "GET" &&
                                   key_it != headers.end() &&
                                   detail::ws_lower(headers["upgrade"]) == "websocket" &&
                                   detail::header_contains_token(headers["connection"], "upgrade") &&
                                   headers["sec-websocket-version"] == "13";
                if (!valid) {
                    close_conn = true;
                } else {
                    std::ostringstream resp;
                    resp << "HTTP/1.1 101 Switching Protocols\r\n"
                         << "Upgrade: websocket\r\n"
                         << "Connection: Upgrade\r\n"
                         << "Sec-WebSocket-Accept: " << detail::websocket_accept_key(key_it->second) << "\r\n\r\n";
                    handshake_response = resp.str();
                    state.handshaked = true;
                    call_open = true;
                    const auto leftover = state.http_buffer.substr(end + 4);
                    state.http_buffer.clear();
                    if (!leftover.empty()) {
                        parse_frames_locked(state, leftover, parsed);
                    }
                }
            } else {
                parse_frames_locked(state, data, parsed);
            }
        }

        if (close_conn) {
            conn->close();
            return;
        }
        if (!handshake_response.empty()) {
            conn->send(std::move(handshake_response));
        }
        if (call_open && on_open) {
            on_open(conn);
        }
        dispatch_frames(conn, parsed);
    }

    void parse_frames_locked(State& state, std::string_view data, ParsedFrames& parsed) {
        state.parser.feed(data, [&parsed](WebSocketMessage msg) {
            if (msg.opcode == WebSocketOp::Ping) {
                parsed.pongs.push_back(std::move(msg.payload));
            } else if (msg.opcode == WebSocketOp::Close) {
                parsed.close = true;
            } else {
                parsed.messages.push_back(std::move(msg));
            }
        });
    }

    void dispatch_frames(const ConnectionPtr& conn, ParsedFrames& parsed) {
        for (const auto& pong : parsed.pongs) {
            conn->send(websocket_frame(pong, WebSocketOp::Pong, false));
        }
        if (parsed.close) {
            conn->send(websocket_frame({}, WebSocketOp::Close, false));
            conn->loop().run_after(std::chrono::milliseconds(10), [conn] { conn->close(); });
            return;
        }
        for (const auto& msg : parsed.messages) {
            if (on_message) {
                on_message(conn, msg);
            }
        }
    }

    TcpServer server_;
    std::mutex mutex_;
    std::unordered_map<socket_t, State> states_;
};

class WebSocketClient {
public:
    using MessageCallback = std::function<void(const WebSocketMessage&)>;
    using OpenCallback = std::function<void()>;

    WebSocketClient() {
        client_.on_connection = [this](const TcpConnection::Ptr& conn) {
            conn_ = conn;
            send_handshake();
        };
        client_.on_message = [this](const TcpConnection::Ptr& conn, std::string_view data) { on_tcp_message(conn, data); };
    }

    bool connect(std::string host, uint16_t port, std::string path = "/") {
        host_ = std::move(host);
        port_ = port;
        path_ = std::move(path);
        return client_.connect(host_, port_);
    }

    void send_text(std::string_view text) {
        if (conn_) {
            conn_->send(websocket_frame(text, WebSocketOp::Text, true));
        }
    }

    void close() {
        if (conn_) {
            conn_->send(websocket_frame({}, WebSocketOp::Close, true));
        }
        client_.stop();
    }

    OpenCallback on_open;
    MessageCallback on_message;

private:
    static std::string random_key() {
        std::array<uint8_t, 16> data {};
        std::random_device rd;
        for (auto& b : data) {
            b = static_cast<uint8_t>(rd());
        }
        return detail::base64_encode(data.data(), data.size());
    }

    void send_handshake() {
        key_ = random_key();
        std::ostringstream req;
        req << "GET " << path_ << " HTTP/1.1\r\n"
            << "Host: " << host_ << ':' << port_ << "\r\n"
            << "Upgrade: websocket\r\n"
            << "Connection: Upgrade\r\n"
            << "Sec-WebSocket-Version: 13\r\n"
            << "Sec-WebSocket-Key: " << key_ << "\r\n\r\n";
        conn_->send(req.str());
    }

    void on_tcp_message(const TcpConnection::Ptr& conn, std::string_view data) {
        if (!handshaked_) {
            http_buffer_.append(data);
            const auto end = http_buffer_.find("\r\n\r\n");
            if (end == std::string::npos) {
                return;
            }
            handshaked_ = validate_handshake_response(http_buffer_);
            const auto leftover = http_buffer_.substr(end + 4);
            http_buffer_.clear();
            if (!handshaked_) {
                conn->close();
                return;
            }
            if (handshaked_ && on_open) {
                on_open();
            }
            if (!leftover.empty()) {
                parser_.feed(leftover, [this](WebSocketMessage msg) {
                    if (on_message) {
                        on_message(msg);
                    }
                });
            }
            return;
        }
        parser_.feed(data, [this](WebSocketMessage msg) {
            if (on_message) {
                on_message(msg);
            }
        });
    }

    bool validate_handshake_response(const std::string& response) const {
        std::istringstream hs(response.substr(0, response.find("\r\n\r\n")));
        std::string version;
        int status = 0;
        hs >> version >> status;
        if (status != 101) {
            return false;
        }
        std::string line;
        std::getline(hs, line);
        std::map<std::string, std::string> headers;
        while (std::getline(hs, line)) {
            if (!line.empty() && line.back() == '\r') {
                line.pop_back();
            }
            const auto colon = line.find(':');
            if (colon == std::string::npos) {
                continue;
            }
            auto name = detail::ws_lower(line.substr(0, colon));
            auto value = line.substr(colon + 1);
            while (!value.empty() && (value.front() == ' ' || value.front() == '\t')) {
                value.erase(value.begin());
            }
            headers[std::move(name)] = std::move(value);
        }
        const auto accept = headers.find("sec-websocket-accept");
        return accept != headers.end() &&
               accept->second == detail::websocket_accept_key(key_) &&
               detail::ws_lower(headers["upgrade"]) == "websocket" &&
               detail::header_contains_token(headers["connection"], "upgrade");
    }

    TcpClient client_;
    TcpConnection::Ptr conn_;
    std::string host_;
    uint16_t port_ = 0;
    std::string path_ = "/";
    std::string key_;
    bool handshaked_ = false;
    std::string http_buffer_;
    WebSocketFrameParser parser_;
};

} // namespace hv
