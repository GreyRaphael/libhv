#pragma once

#include "tcp.hpp"

#include <cstdint>
#include <functional>
#include <map>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace hv {

enum class MqttType : uint8_t {
    Connect = 1,
    ConnAck = 2,
    Publish = 3,
    PubAck = 4,
    Subscribe = 8,
    SubAck = 9,
    PingReq = 12,
    PingResp = 13,
    Disconnect = 14,
};

struct MqttMessage {
    std::string topic;
    std::string payload;
    uint8_t qos = 0;
    bool retain = false;
};

namespace detail {

inline void mqtt_write_u16(std::string& out, uint16_t v) {
    out.push_back(static_cast<char>((v >> 8) & 0xff));
    out.push_back(static_cast<char>(v & 0xff));
}

inline uint16_t mqtt_read_u16(const std::string& in, size_t pos) {
    return static_cast<uint16_t>((uint8_t(in[pos]) << 8) | uint8_t(in[pos + 1]));
}

inline void mqtt_write_string(std::string& out, std::string_view s) {
    mqtt_write_u16(out, static_cast<uint16_t>(s.size()));
    out.append(s);
}

inline bool mqtt_read_string(const std::string& in, size_t& pos, std::string& out) {
    if (pos + 2 > in.size()) {
        return false;
    }
    const size_t len = mqtt_read_u16(in, pos);
    pos += 2;
    if (pos + len > in.size()) {
        return false;
    }
    out = in.substr(pos, len);
    pos += len;
    return true;
}

inline std::string mqtt_varint(size_t value) {
    std::string out;
    do {
        uint8_t byte = static_cast<uint8_t>(value % 128);
        value /= 128;
        if (value > 0) {
            byte |= 0x80;
        }
        out.push_back(static_cast<char>(byte));
    } while (value > 0);
    return out;
}

inline std::string mqtt_packet(uint8_t header, std::string body) {
    std::string out;
    out.push_back(static_cast<char>(header));
    out += mqtt_varint(body.size());
    out += body;
    return out;
}

} // namespace detail

class MqttPacketParser {
public:
    using Callback = std::function<void(uint8_t, std::string)>;

    void feed(std::string_view data, const Callback& cb) {
        buffer_.append(data);
        while (buffer_.size() >= 2) {
            size_t multiplier = 1;
            size_t value = 0;
            size_t pos = 1;
            uint8_t encoded = 0;
            do {
                if (pos >= buffer_.size()) {
                    return;
                }
                encoded = static_cast<uint8_t>(buffer_[pos++]);
                value += (encoded & 127) * multiplier;
                multiplier *= 128;
                if (multiplier > 128 * 128 * 128 * 128) {
                    buffer_.clear();
                    return;
                }
            } while ((encoded & 128) != 0);

            if (buffer_.size() < pos + value) {
                return;
            }
            const uint8_t header = static_cast<uint8_t>(buffer_[0]);
            std::string body = buffer_.substr(pos, value);
            buffer_.erase(0, pos + value);
            cb(header, std::move(body));
        }
    }

private:
    std::string buffer_;
};

class MqttClient {
public:
    using ConnectCallback = std::function<void(bool)>;
    using MessageCallback = std::function<void(const MqttMessage&)>;

    MqttClient() {
        client_.on_connection = [this](const TcpConnection::Ptr&) { send_connect(); };
        client_.on_message = [this](const TcpConnection::Ptr&, std::string_view data) {
            parser_.feed(data, [this](uint8_t header, std::string body) { handle_packet(header, std::move(body)); });
        };
    }

    bool connect(std::string host, uint16_t port = 1883, std::string client_id = "hv-client") {
        client_id_ = std::move(client_id);
        return client_.connect(std::move(host), port);
    }

    void publish(std::string topic, std::string payload, bool retain = false) {
        std::string body;
        detail::mqtt_write_string(body, topic);
        body += payload;
        client_.send(detail::mqtt_packet(static_cast<uint8_t>(0x30 | (retain ? 0x01 : 0x00)), std::move(body)));
    }

    void subscribe(std::string topic, uint8_t qos = 0) {
        std::string body;
        detail::mqtt_write_u16(body, ++packet_id_);
        detail::mqtt_write_string(body, topic);
        body.push_back(static_cast<char>(qos));
        client_.send(detail::mqtt_packet(0x82, std::move(body)));
    }

    void disconnect() {
        client_.send(detail::mqtt_packet(0xE0, {}));
        client_.stop();
    }

    ConnectCallback on_connect;
    MessageCallback on_message;

private:
    void send_connect() {
        std::string body;
        detail::mqtt_write_string(body, "MQTT");
        body.push_back(4);      // MQTT 3.1.1
        body.push_back(0x02);   // clean session
        detail::mqtt_write_u16(body, 60);
        detail::mqtt_write_string(body, client_id_);
        client_.send(detail::mqtt_packet(0x10, std::move(body)));
    }

    void handle_packet(uint8_t header, std::string body) {
        const auto type = static_cast<MqttType>(header >> 4);
        if (type == MqttType::ConnAck) {
            const bool ok = body.size() >= 2 && body[1] == 0;
            if (on_connect) {
                on_connect(ok);
            }
        } else if (type == MqttType::Publish) {
            size_t pos = 0;
            MqttMessage msg;
            msg.retain = (header & 0x01) != 0;
            msg.qos = static_cast<uint8_t>((header >> 1) & 0x03);
            if (detail::mqtt_read_string(body, pos, msg.topic)) {
                msg.payload = body.substr(pos);
                if (on_message) {
                    on_message(msg);
                }
            }
        }
    }

    TcpClient client_;
    MqttPacketParser parser_;
    std::string client_id_ = "hv-client";
    uint16_t packet_id_ = 0;
};

class MqttServer {
public:
    using ConnectionPtr = TcpConnection::Ptr;
    using MessageCallback = std::function<void(const ConnectionPtr&, const MqttMessage&)>;
    using ConnectCallback = std::function<void(const ConnectionPtr&, std::string_view client_id)>;

    MqttServer() {
        server_.on_message = [this](const ConnectionPtr& conn, std::string_view data) { handle_data(conn, data); };
        server_.on_close = [this](const ConnectionPtr& conn) {
            std::lock_guard lock(mutex_);
            clients_.erase(conn->id());
        };
    }

    void set_thread_num(size_t threads, TcpServer::ThreadMode mode = TcpServer::ThreadMode::OneAcceptorMultiWorkers) {
        server_.set_thread_num(threads, mode);
    }
    bool start(std::string host, uint16_t port = 1883) { return server_.start(std::move(host), port); }
    bool start_unix(std::string path) { return server_.start_unix(std::move(path)); }
    void stop() { server_.stop(); }

    void publish(const ConnectionPtr& conn, std::string topic, std::string payload) {
        std::string body;
        detail::mqtt_write_string(body, topic);
        body += payload;
        conn->send(detail::mqtt_packet(0x30, std::move(body)));
    }

    ConnectCallback on_connect;
    MessageCallback on_message;

private:
    struct ClientState {
        MqttPacketParser parser;
        std::string client_id;
    };

    struct ServerAction {
        enum class Type {
            Send,
            Close,
            Connect,
            Message,
        };

        Type type;
        std::string data;
        std::string client_id;
        MqttMessage message;
    };

    void handle_data(const ConnectionPtr& conn, std::string_view data) {
        std::vector<ServerAction> actions;
        {
            std::lock_guard lock(mutex_);
            auto& state = clients_[conn->id()];
            state.parser.feed(data, [this, &state, &actions](uint8_t header, std::string body) {
                handle_packet_locked(state, header, std::move(body), actions);
            });
        }
        dispatch_actions(conn, actions);
    }

    void handle_packet_locked(ClientState& state, uint8_t header, std::string body, std::vector<ServerAction>& actions) {
        const auto type = static_cast<MqttType>(header >> 4);
        if (type == MqttType::Connect) {
            size_t pos = 0;
            std::string protocol;
            if (!detail::mqtt_read_string(body, pos, protocol) || pos + 4 > body.size()) {
                actions.push_back(ServerAction{ServerAction::Type::Close});
                return;
            }
            pos += 4; // version, flags, keepalive
            detail::mqtt_read_string(body, pos, state.client_id);
            actions.push_back(ServerAction{ServerAction::Type::Send, detail::mqtt_packet(0x20, std::string("\0\0", 2))});
            actions.push_back(ServerAction{ServerAction::Type::Connect, {}, state.client_id});
        } else if (type == MqttType::Publish) {
            size_t pos = 0;
            MqttMessage msg;
            msg.retain = (header & 0x01) != 0;
            msg.qos = static_cast<uint8_t>((header >> 1) & 0x03);
            if (detail::mqtt_read_string(body, pos, msg.topic)) {
                msg.payload = body.substr(pos);
                actions.push_back(ServerAction{ServerAction::Type::Message, {}, {}, std::move(msg)});
            }
        } else if (type == MqttType::Subscribe) {
            if (body.size() >= 2) {
                std::string resp;
                resp.push_back(body[0]);
                resp.push_back(body[1]);
                resp.push_back(0);
                actions.push_back(ServerAction{ServerAction::Type::Send, detail::mqtt_packet(0x90, std::move(resp))});
            }
        } else if (type == MqttType::PingReq) {
            actions.push_back(ServerAction{ServerAction::Type::Send, detail::mqtt_packet(0xD0, {})});
        } else if (type == MqttType::Disconnect) {
            actions.push_back(ServerAction{ServerAction::Type::Close});
        }
    }

    void dispatch_actions(const ConnectionPtr& conn, const std::vector<ServerAction>& actions) {
        for (const auto& action : actions) {
            if (action.type == ServerAction::Type::Send) {
                conn->send(action.data);
            } else if (action.type == ServerAction::Type::Close) {
                conn->loop().run_after(std::chrono::milliseconds(10), [conn] { conn->close(); });
                return;
            } else if (action.type == ServerAction::Type::Connect) {
                if (on_connect) {
                    on_connect(conn, action.client_id);
                }
            } else if (action.type == ServerAction::Type::Message) {
                if (on_message) {
                    on_message(conn, action.message);
                }
            }
        }
    }

    TcpServer server_;
    std::mutex mutex_;
    std::unordered_map<socket_t, ClientState> clients_;
};

} // namespace hv
