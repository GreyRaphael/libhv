# README

## network mode

- `OneAcceptorMultiWorkers`：一个 listen fd，一个 acceptor，多个 worker(popular)
- `MultiAcceptors`：一个 listen fd，多个 acceptor/worker(windows + Linux)
- `ReusePort`：多个 listen fd，多个 acceptor/worker，每个 fd 设置 `SO_REUSEPORT`(windows not support)