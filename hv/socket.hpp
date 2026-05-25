#pragma once

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

#if defined(_WIN32)
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#include <afunix.h>
#include <io.h>
#pragma comment(lib, "ws2_32.lib")
#define HV_HAS_UNIX_DOMAIN_SOCKET 1
#else
#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>
#if defined(__unix__) || defined(__APPLE__)
#include <sys/un.h>
#define HV_HAS_UNIX_DOMAIN_SOCKET 1
#endif
#endif

namespace hv {

#if defined(_WIN32)
using socket_t = SOCKET;
inline constexpr socket_t invalid_socket = INVALID_SOCKET;
#else
using socket_t = int;
inline constexpr socket_t invalid_socket = -1;
#endif

class SocketRuntime {
public:
    SocketRuntime() {
#if defined(_WIN32)
        WSADATA wsa {};
        const int rc = WSAStartup(MAKEWORD(2, 2), &wsa);
        if (rc != 0) {
            throw std::system_error(rc, std::system_category(), "WSAStartup");
        }
#endif
    }

    ~SocketRuntime() {
#if defined(_WIN32)
        WSACleanup();
#endif
    }

    SocketRuntime(const SocketRuntime&) = delete;
    SocketRuntime& operator=(const SocketRuntime&) = delete;
};

inline void ensure_socket_runtime() {
    static SocketRuntime runtime;
    (void)runtime;
}

inline int socket_last_error() {
#if defined(_WIN32)
    return WSAGetLastError();
#else
    return errno;
#endif
}

inline bool would_block(int ec = socket_last_error()) {
#if defined(_WIN32)
    return ec == WSAEWOULDBLOCK || ec == WSAEINPROGRESS || ec == WSAEALREADY;
#else
    return ec == EWOULDBLOCK || ec == EAGAIN || ec == EINPROGRESS || ec == EALREADY;
#endif
}

inline bool interrupted(int ec = socket_last_error()) {
#if defined(_WIN32)
    (void)ec;
    return false;
#else
    return ec == EINTR;
#endif
}

inline void close_socket(socket_t fd) {
    if (fd == invalid_socket) {
        return;
    }
#if defined(_WIN32)
    closesocket(fd);
#else
    close(fd);
#endif
}

inline bool set_no_sigpipe(socket_t fd, bool enabled = true) {
#if defined(SO_NOSIGPIPE)
    int opt = enabled ? 1 : 0;
    return setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, reinterpret_cast<const char*>(&opt), sizeof(opt)) == 0;
#else
    (void)fd;
    (void)enabled;
    return true;
#endif
}

inline socket_t create_socket(int family, int type, int protocol) {
#if defined(_WIN32)
    return ::WSASocketW(family, type, protocol, nullptr, 0, WSA_FLAG_OVERLAPPED);
#else
    socket_t fd = ::socket(family, type, protocol);
    if (fd != invalid_socket && type == SOCK_STREAM) {
        set_no_sigpipe(fd);
    }
    return fd;
#endif
}

inline int unlink_path(const char* path) {
#if defined(_WIN32)
    return _unlink(path);
#else
    return ::unlink(path);
#endif
}

inline bool set_nonblocking(socket_t fd, bool enabled = true) {
#if defined(_WIN32)
    u_long mode = enabled ? 1UL : 0UL;
    return ioctlsocket(fd, FIONBIO, &mode) == 0;
#else
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0) {
        return false;
    }
    if (enabled) {
        flags |= O_NONBLOCK;
    } else {
        flags &= ~O_NONBLOCK;
    }
    return fcntl(fd, F_SETFL, flags) == 0;
#endif
}

inline bool set_reuseaddr(socket_t fd, bool enabled = true) {
    int opt = enabled ? 1 : 0;
    return setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, reinterpret_cast<const char*>(&opt), sizeof(opt)) == 0;
}

inline bool supports_reuseport() {
#if defined(SO_REUSEPORT)
    return true;
#else
    return false;
#endif
}

inline bool set_reuseport(socket_t fd, bool enabled = true) {
#if defined(SO_REUSEPORT)
    int opt = enabled ? 1 : 0;
    return setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, reinterpret_cast<const char*>(&opt), sizeof(opt)) == 0;
#else
    (void)fd;
    return !enabled;
#endif
}

inline bool set_nodelay(socket_t fd, bool enabled = true) {
    int opt = enabled ? 1 : 0;
    return setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, reinterpret_cast<const char*>(&opt), sizeof(opt)) == 0;
}

inline int recv_socket(socket_t fd, char* data, int size, int flags = 0) {
    int n = 0;
    do {
        n = static_cast<int>(::recv(fd, data, size, flags));
    } while (n < 0 && interrupted());
    return n;
}

inline int send_socket(socket_t fd, const char* data, int size, int flags = 0) {
#if !defined(_WIN32) && defined(MSG_NOSIGNAL)
    flags |= MSG_NOSIGNAL;
#endif
    int n = 0;
    do {
        n = static_cast<int>(::send(fd, data, size, flags));
    } while (n < 0 && interrupted());
    return n;
}

inline socket_t accept_socket(socket_t fd, sockaddr* addr, socklen_t* len) {
    while (true) {
        socket_t client = ::accept(fd, addr, len);
        if (client != invalid_socket || !interrupted()) {
            return client;
        }
    }
}

inline int recvfrom_socket(socket_t fd, char* data, int size, int flags, sockaddr* peer, socklen_t* peer_len) {
    int n = 0;
    do {
        n = static_cast<int>(::recvfrom(fd, data, size, flags, peer, peer_len));
    } while (n < 0 && interrupted());
    return n;
}

inline int sendto_socket(socket_t fd, const char* data, int size, int flags, const sockaddr* peer, socklen_t peer_len) {
    int n = 0;
    do {
        n = static_cast<int>(::sendto(fd, data, size, flags, peer, peer_len));
    } while (n < 0 && interrupted());
    return n;
}

inline std::string sockaddr_to_string(const sockaddr* addr, socklen_t len) {
    (void)len;
    char host[NI_MAXHOST] {};
    char serv[NI_MAXSERV] {};
    if (addr && getnameinfo(addr, len, host, sizeof(host), serv, sizeof(serv), NI_NUMERICHOST | NI_NUMERICSERV) == 0) {
        return std::string(host) + ":" + serv;
    }
    return {};
}

struct Endpoint {
    std::string host = "0.0.0.0";
    uint16_t port = 0;
    bool unix_domain = false;
    std::string path;
};

inline Endpoint endpoint(std::string host, uint16_t port) {
    Endpoint ep;
    ep.host = std::move(host);
    ep.port = port;
    return ep;
}

inline Endpoint unix_endpoint(std::string path) {
    Endpoint ep;
    ep.unix_domain = true;
    ep.path = std::move(path);
    return ep;
}

inline void free_resolved(std::vector<addrinfo>& infos) {
    for (auto& ai : infos) {
        std::free(ai.ai_addr);
        ai.ai_addr = nullptr;
    }
    infos.clear();
}

inline std::vector<addrinfo> resolve_tcp(std::string_view host, uint16_t port, bool passive = false) {
    ensure_socket_runtime();
    addrinfo hints {};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_protocol = IPPROTO_TCP;
    if (passive) {
        hints.ai_flags = AI_PASSIVE;
    }

    addrinfo* result = nullptr;
    const std::string service = std::to_string(port);
    const std::string host_copy(host);
    const char* host_ptr = host.empty() ? nullptr : host_copy.c_str();
    const int rc = getaddrinfo(host_ptr, service.c_str(), &hints, &result);
    if (rc != 0) {
        return {};
    }

    std::vector<addrinfo> out;
    for (addrinfo* ai = result; ai; ai = ai->ai_next) {
        void* addr = std::malloc(ai->ai_addrlen);
        if (!addr) {
            continue;
        }
        std::memcpy(addr, ai->ai_addr, ai->ai_addrlen);
        
        addrinfo copy = *ai;
        copy.ai_addr = static_cast<sockaddr*>(addr);
        copy.ai_next = nullptr;
        try {
            out.push_back(copy);
        } catch (...) {
            std::free(addr);
            free_resolved(out);
            freeaddrinfo(result);
            throw;
        }
    }
    freeaddrinfo(result);
    return out;
}

inline socket_t make_tcp_listen_socket(const Endpoint& ep, int backlog = 128, bool reuse_port = false) {
    ensure_socket_runtime();
    if (reuse_port && !supports_reuseport()) {
        return invalid_socket;
    }
    if (ep.unix_domain) {
#if defined(HV_HAS_UNIX_DOMAIN_SOCKET)
        if (reuse_port) {
            return invalid_socket;
        }
        socket_t fd = create_socket(AF_UNIX, SOCK_STREAM, 0);
        if (fd == invalid_socket) {
            return invalid_socket;
        }
        sockaddr_un addr {};
        addr.sun_family = AF_UNIX;
        if (ep.path.size() >= sizeof(addr.sun_path)) {
            close_socket(fd);
            return invalid_socket;
        }
        std::snprintf(addr.sun_path, sizeof(addr.sun_path), "%s", ep.path.c_str());
        unlink_path(ep.path.c_str());
        if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0 || ::listen(fd, backlog) != 0 || !set_nonblocking(fd)) {
            close_socket(fd);
            return invalid_socket;
        }
        return fd;
#else
        return invalid_socket;
#endif
    }

    auto infos = resolve_tcp(ep.host, ep.port, true);
    socket_t listen_fd = invalid_socket;
    for (const auto& ai : infos) {
        socket_t fd = create_socket(ai.ai_family, ai.ai_socktype, ai.ai_protocol);
        if (fd == invalid_socket) {
            continue;
        }
        set_reuseaddr(fd);
        if (reuse_port && !set_reuseport(fd)) {
            close_socket(fd);
            continue;
        }
        if (::bind(fd, ai.ai_addr, static_cast<socklen_t>(ai.ai_addrlen)) == 0 && ::listen(fd, backlog) == 0 && set_nonblocking(fd)) {
            listen_fd = fd;
            break;
        }
        close_socket(fd);
    }
    free_resolved(infos);
    return listen_fd;
}

inline socket_t make_udp_socket(const Endpoint& ep) {
    ensure_socket_runtime();
    addrinfo hints {};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_DGRAM;
    hints.ai_flags = AI_PASSIVE;

    addrinfo* result = nullptr;
    const std::string service = std::to_string(ep.port);
    const char* host_ptr = ep.host.empty() ? nullptr : ep.host.c_str();
    if (getaddrinfo(host_ptr, service.c_str(), &hints, &result) != 0) {
        return invalid_socket;
    }

    socket_t out = invalid_socket;
    for (addrinfo* ai = result; ai; ai = ai->ai_next) {
        socket_t fd = create_socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
        if (fd == invalid_socket) {
            continue;
        }
        set_reuseaddr(fd);
        if (::bind(fd, ai->ai_addr, static_cast<socklen_t>(ai->ai_addrlen)) == 0 && set_nonblocking(fd)) {
            out = fd;
            break;
        }
        close_socket(fd);
    }
    freeaddrinfo(result);
    return out;
}

inline socket_t connect_socket_nonblocking(const Endpoint& ep) {
    ensure_socket_runtime();
    if (ep.unix_domain) {
#if defined(HV_HAS_UNIX_DOMAIN_SOCKET)
        socket_t fd = create_socket(AF_UNIX, SOCK_STREAM, 0);
        if (fd == invalid_socket) {
            return invalid_socket;
        }
        if (!set_nonblocking(fd)) {
            close_socket(fd);
            return invalid_socket;
        }
        sockaddr_un addr {};
        addr.sun_family = AF_UNIX;
        if (ep.path.size() >= sizeof(addr.sun_path)) {
            close_socket(fd);
            return invalid_socket;
        }
        std::snprintf(addr.sun_path, sizeof(addr.sun_path), "%s", ep.path.c_str());
        if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0 && !would_block() && !interrupted()) {
            close_socket(fd);
            return invalid_socket;
        }
        return fd;
#else
        return invalid_socket;
#endif
    }

    auto infos = resolve_tcp(ep.host, ep.port, false);
    socket_t out = invalid_socket;
    for (const auto& ai : infos) {
        socket_t fd = create_socket(ai.ai_family, ai.ai_socktype, ai.ai_protocol);
        if (fd == invalid_socket) {
            continue;
        }
        if (!set_nonblocking(fd)) {
            close_socket(fd);
            continue;
        }
        set_nodelay(fd);
        if (::connect(fd, ai.ai_addr, static_cast<socklen_t>(ai.ai_addrlen)) == 0 || would_block() || interrupted()) {
            out = fd;
            break;
        }
        close_socket(fd);
    }
    free_resolved(infos);
    return out;
}

inline bool socket_connect_finished(socket_t fd) {
    int err = 0;
    socklen_t len = sizeof(err);
    if (getsockopt(fd, SOL_SOCKET, SO_ERROR, reinterpret_cast<char*>(&err), &len) != 0) {
        return false;
    }
    return err == 0;
}

} // namespace hv
