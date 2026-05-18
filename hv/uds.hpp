#pragma once

#include "tcp.hpp"

namespace hv {

using UnixDomainEndpoint = Endpoint;

inline Endpoint uds(std::string path) {
    return unix_endpoint(std::move(path));
}

class UnixDomainServer : public TcpServer {
public:
    bool start(std::string path, int backlog = 128) {
        return TcpServer::start_unix(std::move(path), backlog);
    }
};

class UnixDomainClient : public TcpClient {
public:
    bool connect(std::string path) {
        return TcpClient::connect_unix(std::move(path));
    }
};

} // namespace hv
