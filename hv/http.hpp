#pragma once

#include "tcp.hpp"

#include <algorithm>
#include <cctype>
#include <map>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>

namespace hv {

inline std::string to_lower(std::string s) {
    std::transform(s.begin(), s.end(), s.begin(), [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    return s;
}

struct HttpRequest {
    std::string method;
    std::string path;
    std::string query;
    std::string version = "HTTP/1.1";
    std::map<std::string, std::string> headers;
    std::string body;

    std::string header(std::string name) const {
        name = to_lower(std::move(name));
        for (const auto& [k, v] : headers) {
            if (to_lower(k) == name) {
                return v;
            }
        }
        return {};
    }

    bool keep_alive() const {
        auto conn = to_lower(header("Connection"));
        return version == "HTTP/1.1" ? conn != "close" : conn == "keep-alive";
    }
};

struct HttpResponse {
    int status = 200;
    std::string reason = "OK";
    std::map<std::string, std::string> headers;
    std::string body;

    static HttpResponse text(std::string body, int status = 200, std::string reason = "OK") {
        HttpResponse resp;
        resp.status = status;
        resp.reason = std::move(reason);
        resp.body = std::move(body);
        resp.headers["Content-Type"] = "text/plain; charset=utf-8";
        return resp;
    }

    std::string serialize(bool keep_alive = false) const {
        std::ostringstream os;
        os << "HTTP/1.1 " << status << ' ' << reason << "\r\n";
        bool has_length = false;
        bool has_connection = false;
        for (const auto& [k, v] : headers) {
            if (to_lower(k) == "content-length") {
                has_length = true;
            }
            if (to_lower(k) == "connection") {
                has_connection = true;
            }
            os << k << ": " << v << "\r\n";
        }
        if (!has_length) {
            os << "Content-Length: " << body.size() << "\r\n";
        }
        if (!has_connection) {
            os << "Connection: " << (keep_alive ? "keep-alive" : "close") << "\r\n";
        }
        os << "\r\n" << body;
        return os.str();
    }
};

class HttpParser {
public:
    using Callback = std::function<void(HttpRequest)>;

    void feed(std::string_view data, const Callback& cb) {
        buffer_.append(data);
        while (true) {
            auto header_end = buffer_.find("\r\n\r\n");
            if (header_end == std::string::npos) {
                if (buffer_.size() > max_header_size) {
                    throw std::runtime_error("HTTP header exceeds max_header_size");
                }
                return;
            }
            if (header_end > max_header_size) {
                throw std::runtime_error("HTTP header exceeds max_header_size");
            }
            const std::string head = buffer_.substr(0, header_end);
            std::istringstream hs(head);
            HttpRequest req;
            std::string target;
            hs >> req.method >> target >> req.version;
            auto qpos = target.find('?');
            req.path = target.substr(0, qpos);
            if (qpos != std::string::npos) {
                req.query = target.substr(qpos + 1);
            }
            std::string line;
            std::getline(hs, line);
            size_t content_length = 0;
            while (std::getline(hs, line)) {
                if (!line.empty() && line.back() == '\r') {
                    line.pop_back();
                }
                auto colon = line.find(':');
                if (colon == std::string::npos) {
                    continue;
                }
                auto key = line.substr(0, colon);
                auto value = line.substr(colon + 1);
                while (!value.empty() && value.front() == ' ') {
                    value.erase(value.begin());
                }
                if (to_lower(key) == "content-length") {
                    try {
                        content_length = static_cast<size_t>(std::stoull(value));
                    } catch (const std::exception&) {
                        throw std::runtime_error("invalid Content-Length");
                    }
                    if (content_length > max_body_size) {
                        throw std::runtime_error("HTTP body exceeds max_body_size");
                    }
                }
                req.headers[std::move(key)] = std::move(value);
            }

            const size_t total = header_end + 4 + content_length;
            if (buffer_.size() < total) {
                return;
            }
            req.body = buffer_.substr(header_end + 4, content_length);
            buffer_.erase(0, total);
            cb(std::move(req));
        }
    }

private:
    static constexpr size_t max_header_size = 64 * 1024;
    static constexpr size_t max_body_size = 16 * 1024 * 1024;
    std::string buffer_;
};

class HttpServer {
public:
    using Handler = std::function<HttpResponse(const HttpRequest&)>;

    HttpServer() {
        server_.on_connection = [this](const TcpConnection::Ptr& conn) {
            conn->set_context(std::make_shared<HttpParser>());
            if (on_connection) {
                on_connection(conn);
            }
        };
        server_.on_message = [this](const TcpConnection::Ptr& conn, std::string_view data) {
            on_tcp_message(conn, data);
        };
        server_.on_close = [this](const TcpConnection::Ptr& conn) {
            if (on_close) {
                on_close(conn);
            }
        };
    }

    void set_thread_num(size_t threads, TcpServer::ThreadMode mode = TcpServer::ThreadMode::OneAcceptorMultiWorkers) {
        server_.set_thread_num(threads, mode);
    }

    void route(std::string method, std::string path, Handler handler) {
        routes_[to_lower(std::move(method)) + " " + std::move(path)] = std::move(handler);
    }

    void GET(std::string path, Handler handler) { route("GET", std::move(path), std::move(handler)); }
    void POST(std::string path, Handler handler) { route("POST", std::move(path), std::move(handler)); }

    bool start(std::string host, uint16_t port) { return server_.start(std::move(host), port); }
    bool start_unix(std::string path) { return server_.start_unix(std::move(path)); }
    void stop() { server_.stop(); }

    TcpConnection::EventCallback on_connection;
    TcpConnection::EventCallback on_close;

private:
    void on_tcp_message(const TcpConnection::Ptr& conn, std::string_view data) {
        auto parser = std::any_cast<std::shared_ptr<HttpParser>>(conn->context());
        try {
            parser->feed(data, [this, conn](HttpRequest req) {
            const auto key = to_lower(req.method) + " " + req.path;
            HttpResponse resp;
            auto it = routes_.find(key);
            if (it == routes_.end()) {
                resp = HttpResponse::text("Not Found", 404, "Not Found");
            } else {
                resp = it->second(req);
            }
            const bool keep = req.keep_alive();
            conn->send(resp.serialize(keep));
            if (!keep) {
                conn->loop().run_after(std::chrono::milliseconds(10), [conn] { conn->close(); });
            }
            });
        } catch (const std::exception&) {
            conn->send(HttpResponse::text("Bad Request", 400, "Bad Request").serialize(false));
            conn->loop().run_after(std::chrono::milliseconds(10), [conn] { conn->close(); });
        }
    }

    TcpServer server_;
    std::unordered_map<std::string, Handler> routes_;
};

struct Url {
    std::string host;
    uint16_t port = 80;
    std::string target = "/";
};

inline std::optional<Url> parse_http_url(std::string_view url) {
    std::string s(url);
    const std::string prefix = "http://";
    if (s.rfind(prefix, 0) == 0) {
        s.erase(0, prefix.size());
    }
    auto slash = s.find('/');
    std::string authority = slash == std::string::npos ? s : s.substr(0, slash);
    Url out;
    out.target = slash == std::string::npos ? "/" : s.substr(slash);
    auto colon = authority.rfind(':');
    if (colon != std::string::npos) {
        out.host = authority.substr(0, colon);
        out.port = static_cast<uint16_t>(std::stoi(authority.substr(colon + 1)));
    } else {
        out.host = authority;
    }
    if (out.host.empty()) {
        return std::nullopt;
    }
    return out;
}

class HttpClient {
public:
    HttpResponse request(std::string method, std::string_view url, std::string body = {},
                         std::map<std::string, std::string> headers = {},
                         std::chrono::milliseconds timeout = std::chrono::seconds(5)) {
        auto parsed = parse_http_url(url);
        if (!parsed) {
            return HttpResponse::text("Bad URL", 400, "Bad Request");
        }
        socket_t fd = connect_blocking(parsed->host, parsed->port, timeout);
        if (fd == invalid_socket) {
            return HttpResponse::text("Connect Failed", 599, "Network Connect Timeout");
        }

#if defined(_WIN32)
        DWORD tv = static_cast<DWORD>(timeout.count());
#else
        struct timeval tv {};
        tv.tv_sec = static_cast<long>(timeout.count() / 1000);
        tv.tv_usec = static_cast<long>((timeout.count() % 1000) * 1000);
#endif
        ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, reinterpret_cast<const char*>(&tv), sizeof(tv));
        ::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, reinterpret_cast<const char*>(&tv), sizeof(tv));

        std::ostringstream req;
        req << method << ' ' << parsed->target << " HTTP/1.1\r\n";
        req << "Host: " << parsed->host << "\r\n";
        req << "Connection: close\r\n";
        if (!body.empty()) {
            req << "Content-Length: " << body.size() << "\r\n";
        }
        for (const auto& [k, v] : headers) {
            req << k << ": " << v << "\r\n";
        }
        req << "\r\n" << body;
        const std::string wire = req.str();
        if (!send_all(fd, wire)) {
            close_socket(fd);
            return HttpResponse::text("Send Failed", 599, "Network Send Error");
        }

        std::string response;
        char buf[8192];
        while (true) {
            const int n = recv_socket(fd, buf, static_cast<int>(sizeof(buf)), 0);
            if (n > 0) {
                response.append(buf, static_cast<size_t>(n));
                continue;
            }
            break;
        }
        close_socket(fd);
        return parse_response(response);
    }

    HttpResponse GET(std::string_view url, std::chrono::milliseconds timeout = std::chrono::seconds(5)) {
        return request("GET", url, {}, {}, timeout);
    }
    HttpResponse POST(std::string_view url, std::string body, std::map<std::string, std::string> headers = {},
                      std::chrono::milliseconds timeout = std::chrono::seconds(5)) {
        return request("POST", url, std::move(body), std::move(headers), timeout);
    }

private:
    static socket_t connect_blocking(std::string_view host, uint16_t port, std::chrono::milliseconds timeout) {
        ensure_socket_runtime();
        auto infos = resolve_tcp(host, port, false);
        socket_t out = invalid_socket;
        for (const auto& ai : infos) {
            socket_t fd = create_socket(ai.ai_family, ai.ai_socktype, ai.ai_protocol);
            if (fd == invalid_socket) {
                continue;
            }

#if defined(_WIN32)
            DWORD tv = static_cast<DWORD>(timeout.count());
#else
            struct timeval tv {};
            tv.tv_sec = static_cast<long>(timeout.count() / 1000);
            tv.tv_usec = static_cast<long>((timeout.count() % 1000) * 1000);
#endif
            ::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, reinterpret_cast<const char*>(&tv), sizeof(tv));

            if (::connect(fd, ai.ai_addr, static_cast<socklen_t>(ai.ai_addrlen)) == 0) {
                out = fd;
                break;
            }
            close_socket(fd);
        }
        free_resolved(infos);
        return out;
    }

    static bool send_all(socket_t fd, std::string_view data) {
        size_t sent = 0;
        while (sent < data.size()) {
            const size_t left = data.size() - sent;
            const int chunk = static_cast<int>(std::min<size_t>(left, 64 * 1024));
            const int n = send_socket(fd, data.data() + sent, chunk, 0);
            if (n <= 0) {
                return false;
            }
            sent += static_cast<size_t>(n);
        }
        return true;
    }

    static HttpResponse parse_response(const std::string& data) {
        HttpResponse resp;
        auto header_end = data.find("\r\n\r\n");
        if (header_end == std::string::npos) {
            resp.status = 0;
            resp.reason = "Invalid Response";
            return resp;
        }
        std::istringstream hs(data.substr(0, header_end));
        std::string version;
        hs >> version >> resp.status;
        std::getline(hs, resp.reason);
        while (!resp.reason.empty() && (resp.reason.front() == ' ' || resp.reason.front() == '\t')) {
            resp.reason.erase(resp.reason.begin());
        }
        if (!resp.reason.empty() && resp.reason.back() == '\r') {
            resp.reason.pop_back();
        }
        std::string line;
        while (std::getline(hs, line)) {
            if (!line.empty() && line.back() == '\r') {
                line.pop_back();
            }
            auto colon = line.find(':');
            if (colon != std::string::npos) {
                auto key = line.substr(0, colon);
                auto value = line.substr(colon + 1);
                while (!value.empty() && value.front() == ' ') {
                    value.erase(value.begin());
                }
                resp.headers[std::move(key)] = std::move(value);
            }
        }
        resp.body = data.substr(header_end + 4);
        const auto transfer_encoding = header_value(resp.headers, "Transfer-Encoding");
        const auto content_length = header_value(resp.headers, "Content-Length");
        if (to_lower(transfer_encoding).find("chunked") != std::string::npos) {
            resp.body = decode_chunked(resp.body);
        } else if (!content_length.empty()) {
            try {
                const auto len = static_cast<size_t>(std::stoull(content_length));
                if (resp.body.size() > len) {
                    resp.body.resize(len);
                }
            } catch (const std::exception&) {
            }
        }
        return resp;
    }

    static std::string header_value(const std::map<std::string, std::string>& headers, std::string name) {
        name = to_lower(std::move(name));
        for (const auto& [key, value] : headers) {
            if (to_lower(key) == name) {
                return value;
            }
        }
        return {};
    }

    static std::string decode_chunked(std::string_view body) {
        std::string out;
        size_t pos = 0;
        while (pos < body.size()) {
            const size_t line_end = body.find("\r\n", pos);
            if (line_end == std::string_view::npos) {
                break;
            }
            const auto size_line = body.substr(pos, line_end - pos);
            size_t semi = size_line.find(';');
            const auto hex = size_line.substr(0, semi);
            size_t chunk_size = 0;
            std::istringstream is{std::string(hex)};
            is >> std::hex >> chunk_size;
            if (!is) {
                break;
            }
            pos = line_end + 2;
            if (chunk_size == 0 || pos + chunk_size > body.size()) {
                break;
            }
            out.append(body.substr(pos, chunk_size));
            pos += chunk_size + 2;
        }
        return out;
    }
};

} // namespace hv
