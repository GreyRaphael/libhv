#pragma once

#include "socket.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#if defined(_WIN32)
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#endif

#if defined(__linux__)
#include <sys/epoll.h>
#if defined(HV_USE_IO_URING)
#include <liburing.h>
#include <poll.h>
#endif
#endif

#if defined(__APPLE__) || defined(__FreeBSD__)
#include <sys/event.h>
#include <sys/time.h>
#endif

namespace hv {

class EventLoop {
public:
    using IoCallback = std::function<void(socket_t)>;
    using Task = std::function<void()>;
    using TimerId = uint64_t;

    struct Channel {
        IoCallback read;
        IoCallback write;
        IoCallback close;
        bool want_read = false;
        bool want_write = false;
    };

    EventLoop();
    ~EventLoop() { stop(); }

    EventLoop(const EventLoop&) = delete;
    EventLoop& operator=(const EventLoop&) = delete;

    static EventLoop* current() { return current_loop_; }

    void add(socket_t fd, Channel channel);
    void modify(socket_t fd, bool want_read, bool want_write);
    void remove(socket_t fd, bool close_fd = false);

    void post(Task task) {
        std::lock_guard lock(mutex_);
        tasks_.push_back(std::move(task));
    }

    TimerId run_after(std::chrono::milliseconds delay, Task task) {
        return add_timer(delay, std::chrono::milliseconds(0), std::move(task));
    }

    TimerId run_every(std::chrono::milliseconds interval, Task task) {
        return add_timer(interval, interval, std::move(task));
    }

    void cancel_timer(TimerId id) {
        std::lock_guard lock(mutex_);
        timers_.erase(id);
    }

    void run();
    void stop() { running_.store(false); }

    bool running() const { return running_.load(); }
    bool in_loop_thread() const { return std::this_thread::get_id() == owner_; }

private:
    struct Timer {
        std::chrono::steady_clock::time_point when;
        std::chrono::milliseconds interval;
        Task task;
    };

    TimerId add_timer(std::chrono::milliseconds delay, std::chrono::milliseconds interval, Task task) {
        std::lock_guard lock(mutex_);
        const TimerId id = ++timer_seq_;
        timers_.emplace(id, Timer{std::chrono::steady_clock::now() + delay, interval, std::move(task)});
        return id;
    }

    void drain_tasks() {
        std::vector<Task> tasks;
        {
            std::lock_guard lock(mutex_);
            tasks.swap(tasks_);
        }
        for (auto& task : tasks) {
            if (task) {
                task();
            }
        }
    }

    void run_due_timers() {
        std::vector<std::pair<TimerId, Task>> due;
        const auto now = std::chrono::steady_clock::now();
        {
            std::lock_guard lock(mutex_);
            for (auto it = timers_.begin(); it != timers_.end();) {
                if (it->second.when <= now) {
                    due.emplace_back(it->first, it->second.task);
                    if (it->second.interval.count() > 0) {
                        it->second.when = now + it->second.interval;
                        ++it;
                    } else {
                        it = timers_.erase(it);
                    }
                } else {
                    ++it;
                }
            }
        }
        for (auto& [id, task] : due) {
            (void)id;
            if (task) {
                task();
            }
        }
    }

    std::chrono::milliseconds compute_timeout() {
        std::chrono::milliseconds timeout(20);
        const auto now = std::chrono::steady_clock::now();
        std::lock_guard lock(mutex_);
        for (const auto& [id, timer] : timers_) {
            (void)id;
            if (timer.when <= now) {
                return std::chrono::milliseconds(0);
            }
            const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(timer.when - now);
            timeout = std::min(timeout, left);
        }
        return timeout;
    }

    // --- IO Engine ---

    struct IoEngine {
        EventLoop& loop;
        explicit IoEngine(EventLoop& l) : loop(l) {}
        IoEngine(const IoEngine&) = delete;
        IoEngine& operator=(const IoEngine&) = delete;
        virtual ~IoEngine() = default;

        virtual void add(socket_t fd, const Channel& ch) = 0;
        virtual void modify(socket_t fd, const Channel& ch) = 0;
        virtual void remove(socket_t fd) = 0;
        // wait for IO events, return number of ready events
        virtual int wait(std::chrono::milliseconds timeout) = 0;
        // dispatch ready events (calls loop.channels_ callbacks)
        virtual void dispatch() = 0;
    };

    friend struct IoEngine;

    IoCallback callback_for(socket_t fd, bool read) {
        std::lock_guard lock(mutex_);
        auto it = channels_.find(fd);
        if (it == channels_.end()) {
            return {};
        }
        return read ? it->second.read : it->second.write;
    }

    // --- SelectEngine (universal fallback) ---

    struct SelectEngine : IoEngine {
        explicit SelectEngine(EventLoop& l) : IoEngine(l) {}

        void add(socket_t fd, const Channel& ch) override {
            (void)ch;
            // fd_set tracked via loop.channels_ during wait()
        }

        void modify(socket_t fd, const Channel& ch) override {
            (void)fd;
            (void)ch;
        }

        void remove(socket_t fd) override {
            (void)fd;
        }

        int wait(std::chrono::milliseconds timeout) override {
            auto& chs = loop.channels_;

            FD_ZERO(&rfds_);
            FD_ZERO(&wfds_);
            read_fds_.clear();
            write_fds_.clear();
            max_fd_ = 0;

            {
                std::lock_guard lock(loop.mutex_);
                for (const auto& [fd, ch] : chs) {
                    if (fd == invalid_socket) {
                        continue;
                    }
                    if (ch.want_read) {
                        FD_SET(fd, &rfds_);
                        read_fds_.push_back(fd);
                    }
                    if (ch.want_write) {
                        FD_SET(fd, &wfds_);
                        write_fds_.push_back(fd);
                    }
                    if (fd > max_fd_) {
                        max_fd_ = fd;
                    }
                }
            }

            if (read_fds_.empty() && write_fds_.empty()) {
                return 0;
            }

            timeval tv {};
            tv.tv_sec = static_cast<long>(timeout.count() / 1000);
            tv.tv_usec = static_cast<long>((timeout.count() % 1000) * 1000);

            return ::select(static_cast<int>(max_fd_ + 1), &rfds_, &wfds_, nullptr, &tv);
        }

        void dispatch() override {
            for (socket_t fd : read_fds_) {
                if (FD_ISSET(fd, &rfds_)) {
                    if (auto cb = loop.callback_for(fd, true)) {
                        cb(fd);
                    }
                }
            }
            for (socket_t fd : write_fds_) {
                if (FD_ISSET(fd, &wfds_)) {
                    if (auto cb = loop.callback_for(fd, false)) {
                        cb(fd);
                    }
                }
            }
        }

    private:
        fd_set rfds_ {};
        fd_set wfds_ {};
        std::vector<socket_t> read_fds_;
        std::vector<socket_t> write_fds_;
        socket_t max_fd_ = 0;
    };

    // --- IocpEngine (Windows) ---

#if defined(_WIN32)
    struct IocpEngine : IoEngine {
        struct State;

        struct Operation {
            OVERLAPPED overlapped {};
            State* state = nullptr;
            bool read = false;
            bool pending = false;
        };

        struct State {
            explicit State(socket_t s)
                : fd(s) {
                read_op.state = this;
                read_op.read = true;
                write_op.state = this;
                write_op.read = false;
            }

            socket_t fd = invalid_socket;
            bool associated = false;
            bool removed = false;
            bool want_read = false;
            bool want_write = false;
            bool fallback_read = false;
            bool fallback_write = false;
            bool datagram = false;
            Operation read_op;
            Operation write_op;
        };

        struct ReadyEvent {
            State* state = nullptr;
            bool read = false;
        };

        explicit IocpEngine(EventLoop& l) : IoEngine(l) {
            iocp_ = ::CreateIoCompletionPort(INVALID_HANDLE_VALUE, nullptr, 0, 0);
            if (!iocp_) {
                throw std::runtime_error("CreateIoCompletionPort failed");
            }
        }

        ~IocpEngine() override {
            if (iocp_) {
                ::CloseHandle(iocp_);
            }
        }

        void add(socket_t fd, const Channel& ch) override {
            auto state = std::make_unique<State>(fd);
            State* ptr = state.get();
            states_[fd] = std::move(state);
            ptr->datagram = is_datagram(fd);
            update_interest(*ptr, ch);
            associate(*ptr);
            arm_read(*ptr);
            arm_write(*ptr);
        }

        void modify(socket_t fd, const Channel& ch) override {
            State* state = find_state(fd);
            if (!state || state->removed) {
                return;
            }
            update_interest(*state, ch);
            if (!state->want_read) {
                state->fallback_read = false;
                cancel(state->read_op);
            }
            if (!state->want_write) {
                state->fallback_write = false;
                cancel(state->write_op);
            }
            arm_read(*state);
            arm_write(*state);
        }

        void remove(socket_t fd) override {
            auto it = states_.find(fd);
            if (it == states_.end()) {
                return;
            }
            auto state = std::move(it->second);
            states_.erase(it);
            state->removed = true;
            state->want_read = false;
            state->want_write = false;
            state->fallback_read = false;
            state->fallback_write = false;
            cancel(state->read_op);
            cancel(state->write_op);
            retired_.push_back(std::move(state));
            cleanup_retired();
        }

        int wait(std::chrono::milliseconds timeout) override {
            ready_.clear();

            poll_fallback(std::chrono::milliseconds(0));
            if (ready_.empty()) {
                if (has_pending_iocp()) {
                    wait_iocp(timeout_ms(timeout));
                    if (ready_.size() < max_events) {
                        poll_fallback(std::chrono::milliseconds(0));
                    }
                } else {
                    poll_fallback(timeout);
                }
            }

            cleanup_retired();
            return static_cast<int>(ready_.size());
        }

        void dispatch() override {
            for (const ReadyEvent& event : ready_) {
                State* state = event.state;
                if (!is_active(state) || state->removed) {
                    continue;
                }

                const socket_t fd = state->fd;
                if (event.read) {
                    if (state->want_read) {
                        if (auto cb = loop.callback_for(fd, true)) {
                            cb(fd);
                        }
                    }
                    if (is_active(state) && state->want_read) {
                        arm_read(*state);
                    }
                } else {
                    if (state->want_write) {
                        if (auto cb = loop.callback_for(fd, false)) {
                            cb(fd);
                        }
                    }
                    if (is_active(state) && state->want_write) {
                        arm_write(*state);
                    }
                }
            }
        }

    private:
        static constexpr size_t max_events = 1024;

        static DWORD timeout_ms(std::chrono::milliseconds timeout) {
            if (timeout.count() <= 0) {
                return 0;
            }
            const auto capped = std::min<int64_t>(timeout.count(), static_cast<int64_t>(std::numeric_limits<DWORD>::max() - 1));
            return static_cast<DWORD>(capped);
        }

        void wait_iocp(DWORD ms) {
            while (ready_.size() < max_events) {
                DWORD bytes = 0;
                ULONG_PTR key = 0;
                OVERLAPPED* overlapped = nullptr;
                const BOOL ok = ::GetQueuedCompletionStatus(iocp_, &bytes, &key, &overlapped, ms);
                (void)bytes;
                (void)key;
                ms = 0;

                if (!overlapped) {
                    (void)ok;
                    break;
                }

                auto* op = reinterpret_cast<Operation*>(overlapped);
                op->pending = false;
                State* state = op->state;
                if (!state || state->removed) {
                    continue;
                }
                if ((op->read && state->want_read) || (!op->read && state->want_write)) {
                    ready_.push_back(ReadyEvent{state, op->read});
                }
            }
        }

        int poll_fallback(std::chrono::milliseconds timeout) {
            fd_set rfds;
            fd_set wfds;
            FD_ZERO(&rfds);
            FD_ZERO(&wfds);

            std::vector<State*> read_states;
            std::vector<State*> write_states;
            for (auto& [fd, state] : states_) {
                if (state->removed) {
                    continue;
                }
                if (state->want_read && state->fallback_read && rfds.fd_count < FD_SETSIZE) {
                    FD_SET(fd, &rfds);
                    read_states.push_back(state.get());
                }
                if (state->want_write && state->fallback_write && wfds.fd_count < FD_SETSIZE) {
                    FD_SET(fd, &wfds);
                    write_states.push_back(state.get());
                }
            }

            if (read_states.empty() && write_states.empty()) {
                return 0;
            }

            timeval tv {};
            tv.tv_sec = static_cast<long>(timeout.count() / 1000);
            tv.tv_usec = static_cast<long>((timeout.count() % 1000) * 1000);
            const int n = ::select(0, read_states.empty() ? nullptr : &rfds, write_states.empty() ? nullptr : &wfds, nullptr, &tv);
            if (n <= 0) {
                return n;
            }

            for (State* state : read_states) {
                if (ready_.size() >= max_events) {
                    break;
                }
                if (is_active(state) && state->want_read && FD_ISSET(state->fd, &rfds)) {
                    ready_.push_back(ReadyEvent{state, true});
                }
            }
            for (State* state : write_states) {
                if (ready_.size() >= max_events) {
                    break;
                }
                if (is_active(state) && state->want_write && FD_ISSET(state->fd, &wfds)) {
                    ready_.push_back(ReadyEvent{state, false});
                }
            }
            return static_cast<int>(ready_.size());
        }

        bool has_pending_iocp() const {
            for (const auto& [fd, state] : states_) {
                (void)fd;
                if (state->read_op.pending || state->write_op.pending) {
                    return true;
                }
            }
            for (const auto& state : retired_) {
                if (state->read_op.pending || state->write_op.pending) {
                    return true;
                }
            }
            return false;
        }

        State* find_state(socket_t fd) {
            auto it = states_.find(fd);
            return it == states_.end() ? nullptr : it->second.get();
        }

        bool is_active(const State* state) const {
            if (!state) {
                return false;
            }
            auto it = states_.find(state->fd);
            return it != states_.end() && it->second.get() == state;
        }

        void update_interest(State& state, const Channel& ch) {
            state.want_read = ch.want_read;
            state.want_write = ch.want_write;
        }

        static bool is_datagram(socket_t fd) {
            int type = 0;
            int len = sizeof(type);
            if (::getsockopt(fd, SOL_SOCKET, SO_TYPE, reinterpret_cast<char*>(&type), &len) != 0) {
                return false;
            }
            return type == SOCK_DGRAM;
        }

        void associate(State& state) {
            if (state.associated) {
                return;
            }
            HANDLE handle = reinterpret_cast<HANDLE>(state.fd);
            HANDLE rc = ::CreateIoCompletionPort(handle, iocp_, static_cast<ULONG_PTR>(state.fd), 0);
            if (!rc) {
                DWORD err = ::GetLastError();
                if (err != ERROR_INVALID_PARAMETER && err != ERROR_INVALID_HANDLE) {
                    throw std::system_error(err, std::system_category(), "CreateIoCompletionPort associate failed");
                }
            }
            state.associated = true;
        }

        void arm_read(State& state) {
            if (state.removed || !state.want_read || state.fallback_read || state.read_op.pending) {
                return;
            }
            if (state.datagram) {
                state.fallback_read = true;
                return;
            }
            issue_recv(state, state.read_op);
        }

        void arm_write(State& state) {
            if (state.removed || !state.want_write || state.fallback_write || state.write_op.pending) {
                return;
            }
            state.fallback_write = true;
        }

        void issue_recv(State& state, Operation& op) {
            op.overlapped = OVERLAPPED{};
            op.pending = true;

            WSABUF buf {0, &zero_byte_};
            DWORD bytes = 0;
            DWORD flags = 0;
            const int rc = ::WSARecv(state.fd, &buf, 1, &bytes, &flags, &op.overlapped, nullptr);
            if (rc == SOCKET_ERROR) {
                const int err = ::WSAGetLastError();
                if (err == WSAEINVAL || err == WSAENOTCONN || err == WSAEOPNOTSUPP) {
                    op.pending = false;
                    state.fallback_read = true;
                } else if (err != WSA_IO_PENDING) {
                    post_failed_completion(state, op);
                }
            }
        }

        void issue_send(State& state, Operation& op) {
            op.overlapped = OVERLAPPED{};
            op.pending = true;

            WSABUF buf {0, &zero_byte_};
            DWORD bytes = 0;
            const int rc = ::WSASend(state.fd, &buf, 1, &bytes, 0, &op.overlapped, nullptr);
            if (rc == SOCKET_ERROR) {
                const int err = ::WSAGetLastError();
                if (err == WSAEINVAL || err == WSAENOTCONN || err == WSAEOPNOTSUPP) {
                    op.pending = false;
                    state.fallback_write = true;
                } else if (err != WSA_IO_PENDING) {
                    post_failed_completion(state, op);
                }
            }
        }

        void post_failed_completion(State& state, Operation& op) {
            if (!::PostQueuedCompletionStatus(iocp_, 0, static_cast<ULONG_PTR>(state.fd), &op.overlapped)) {
                op.pending = false;
            }
        }

        void cancel(Operation& op) {
            if (!op.pending || !op.state) {
                return;
            }
#if defined(_WIN32_WINNT) && _WIN32_WINNT >= 0x0600
            ::CancelIoEx(reinterpret_cast<HANDLE>(op.state->fd), &op.overlapped);
#else
            ::CancelIo(reinterpret_cast<HANDLE>(op.state->fd));
#endif
        }

        void cleanup_retired() {
            for (auto it = retired_.begin(); it != retired_.end();) {
                const State& state = **it;
                if (!state.read_op.pending && !state.write_op.pending) {
                    it = retired_.erase(it);
                } else {
                    ++it;
                }
            }
        }

        HANDLE iocp_ = nullptr;
        char zero_byte_ = 0;
        std::unordered_map<socket_t, std::unique_ptr<State>> states_;
        std::vector<std::unique_ptr<State>> retired_;
        std::vector<ReadyEvent> ready_;
    };
#endif

    // --- IoUringEngine (Linux, optional) ---

#if defined(__linux__) && defined(HV_USE_IO_URING)
    struct IoUringEngine : IoEngine {
        struct State;

        struct Operation {
            State* state = nullptr;
            bool read = false;
            bool pending = false;
        };

        struct State {
            explicit State(socket_t s)
                : fd(s) {
                read_op.state = this;
                read_op.read = true;
                write_op.state = this;
                write_op.read = false;
            }

            socket_t fd = invalid_socket;
            bool removed = false;
            bool want_read = false;
            bool want_write = false;
            Operation read_op;
            Operation write_op;
        };

        struct ReadyEvent {
            State* state = nullptr;
            bool read = false;
        };

        explicit IoUringEngine(EventLoop& l) : IoEngine(l) {
            const int rc = ::io_uring_queue_init(queue_entries, &ring_, 0);
            if (rc < 0) {
                throw std::runtime_error("io_uring_queue_init failed");
            }
            initialized_ = true;
        }

        ~IoUringEngine() override {
            if (initialized_) {
                ::io_uring_queue_exit(&ring_);
            }
        }

        void add(socket_t fd, const Channel& ch) override {
            auto state = std::make_unique<State>(fd);
            State* ptr = state.get();
            states_[fd] = std::move(state);
            update_interest(*ptr, ch);
            arm_read(*ptr);
            arm_write(*ptr);
        }

        void modify(socket_t fd, const Channel& ch) override {
            State* state = find_state(fd);
            if (!state || state->removed) {
                return;
            }
            update_interest(*state, ch);
            if (!state->want_read) {
                cancel(state->read_op);
            }
            if (!state->want_write) {
                cancel(state->write_op);
            }
            arm_read(*state);
            arm_write(*state);
        }

        void remove(socket_t fd) override {
            auto it = states_.find(fd);
            if (it == states_.end()) {
                return;
            }
            auto state = std::move(it->second);
            states_.erase(it);
            state->removed = true;
            state->want_read = false;
            state->want_write = false;
            cancel(state->read_op);
            cancel(state->write_op);
            retired_.push_back(std::move(state));
            cleanup_retired();
        }

        int wait(std::chrono::milliseconds timeout) override {
            ready_.clear();
            ::io_uring_submit(&ring_);

            struct io_uring_cqe* cqe = nullptr;
            struct __kernel_timespec ts = timeout_ts(timeout);
            int rc = ::io_uring_wait_cqe_timeout(&ring_, &cqe, &ts);
            if (rc < 0) {
                cleanup_retired();
                return 0;
            }

            process_cqe(cqe);
            ::io_uring_cqe_seen(&ring_, cqe);

            while (ready_.size() < max_events && ::io_uring_peek_cqe(&ring_, &cqe) == 0) {
                process_cqe(cqe);
                ::io_uring_cqe_seen(&ring_, cqe);
            }

            cleanup_retired();
            return static_cast<int>(ready_.size());
        }

        void dispatch() override {
            for (const ReadyEvent& event : ready_) {
                State* state = event.state;
                if (!is_active(state) || state->removed) {
                    continue;
                }

                const socket_t fd = state->fd;
                if (event.read) {
                    if (state->want_read) {
                        if (auto cb = loop.callback_for(fd, true)) {
                            cb(fd);
                        }
                    }
                    if (is_active(state) && state->want_read) {
                        arm_read(*state);
                    }
                } else {
                    if (state->want_write) {
                        if (auto cb = loop.callback_for(fd, false)) {
                            cb(fd);
                        }
                    }
                    if (is_active(state) && state->want_write) {
                        arm_write(*state);
                    }
                }
            }
        }

    private:
        static constexpr unsigned queue_entries = 1024;
        static constexpr size_t max_events = 1024;

        static struct __kernel_timespec timeout_ts(std::chrono::milliseconds timeout) {
            const auto count = std::max<int64_t>(timeout.count(), 0);
            struct __kernel_timespec ts {};
            ts.tv_sec = static_cast<decltype(ts.tv_sec)>(count / 1000);
            ts.tv_nsec = static_cast<decltype(ts.tv_nsec)>((count % 1000) * 1000000);
            return ts;
        }

        static unsigned read_poll_mask() {
            unsigned mask = POLLIN | POLLERR | POLLHUP;
#if defined(POLLRDHUP)
            mask |= POLLRDHUP;
#endif
            return mask;
        }

        static unsigned write_poll_mask() {
            return POLLOUT | POLLERR | POLLHUP;
        }

        State* find_state(socket_t fd) {
            auto it = states_.find(fd);
            return it == states_.end() ? nullptr : it->second.get();
        }

        bool is_active(const State* state) const {
            if (!state) {
                return false;
            }
            auto it = states_.find(state->fd);
            return it != states_.end() && it->second.get() == state;
        }

        void update_interest(State& state, const Channel& ch) {
            state.want_read = ch.want_read;
            state.want_write = ch.want_write;
        }

        struct io_uring_sqe* get_sqe() {
            if (struct io_uring_sqe* sqe = ::io_uring_get_sqe(&ring_)) {
                return sqe;
            }
            ::io_uring_submit(&ring_);
            struct io_uring_sqe* sqe = ::io_uring_get_sqe(&ring_);
            if (!sqe) {
                throw std::runtime_error("io_uring_get_sqe failed");
            }
            return sqe;
        }

        void arm_read(State& state) {
            if (state.removed || !state.want_read || state.read_op.pending) {
                return;
            }
            arm_poll(state, state.read_op, read_poll_mask());
        }

        void arm_write(State& state) {
            if (state.removed || !state.want_write || state.write_op.pending) {
                return;
            }
            arm_poll(state, state.write_op, write_poll_mask());
        }

        void arm_poll(State& state, Operation& op, unsigned mask) {
            struct io_uring_sqe* sqe = get_sqe();
            op.pending = true;
            ::io_uring_prep_poll_add(sqe, state.fd, mask);
            ::io_uring_sqe_set_data(sqe, &op);
        }

        void cancel(Operation& op) {
            if (!op.pending) {
                return;
            }
            struct io_uring_sqe* sqe = get_sqe();
            ::io_uring_prep_poll_remove(sqe, reinterpret_cast<__u64>(&op));
            ::io_uring_sqe_set_data(sqe, nullptr);
        }

        void process_cqe(struct io_uring_cqe* cqe) {
            if (!cqe) {
                return;
            }
            auto* op = static_cast<Operation*>(::io_uring_cqe_get_data(cqe));
            if (!op) {
                return;
            }

            op->pending = false;
            State* state = op->state;
            if (!state || state->removed) {
                return;
            }

            const bool interested = op->read ? state->want_read : state->want_write;
            if (cqe->res == -ECANCELED) {
                if (interested) {
                    if (op->read) {
                        arm_read(*state);
                    } else {
                        arm_write(*state);
                    }
                }
                return;
            }
            if (!interested) {
                return;
            }

            const unsigned mask = cqe->res >= 0 ? static_cast<unsigned>(cqe->res) : (op->read ? read_poll_mask() : write_poll_mask());
            const unsigned wanted = op->read ? read_poll_mask() : write_poll_mask();
            if (cqe->res < 0 || (mask & wanted) != 0) {
                ready_.push_back(ReadyEvent{state, op->read});
            }
        }

        void cleanup_retired() {
            for (auto it = retired_.begin(); it != retired_.end();) {
                const State& state = **it;
                if (!state.read_op.pending && !state.write_op.pending) {
                    it = retired_.erase(it);
                } else {
                    ++it;
                }
            }
        }

        struct io_uring ring_ {};
        bool initialized_ = false;
        std::unordered_map<socket_t, std::unique_ptr<State>> states_;
        std::vector<std::unique_ptr<State>> retired_;
        std::vector<ReadyEvent> ready_;
    };
#endif

    // --- EpollEngine (Linux) ---

#if defined(__linux__)
    struct EpollEngine : IoEngine {
        explicit EpollEngine(EventLoop& l) : IoEngine(l) {
            epfd_ = ::epoll_create1(EPOLL_CLOEXEC);
            if (epfd_ < 0) {
                throw std::runtime_error("epoll_create1 failed");
            }
        }

        ~EpollEngine() override {
            if (epfd_ >= 0) {
                ::close(epfd_);
            }
        }

        void add(socket_t fd, const Channel& ch) override {
            struct ::epoll_event ev {};
            ev.events = EPOLLET;
            if (ch.want_read)  ev.events |= EPOLLIN;
            if (ch.want_write) ev.events |= EPOLLOUT;
            ev.data.fd = fd;
            if (::epoll_ctl(epfd_, EPOLL_CTL_ADD, fd, &ev) < 0) {
                throw std::runtime_error("epoll_ctl ADD failed");
            }
        }

        void modify(socket_t fd, const Channel& ch) override {
            struct ::epoll_event ev {};
            ev.events = EPOLLET;
            if (ch.want_read)  ev.events |= EPOLLIN;
            if (ch.want_write) ev.events |= EPOLLOUT;
            ev.data.fd = fd;
            if (::epoll_ctl(epfd_, EPOLL_CTL_MOD, fd, &ev) < 0) {
                if (errno == ENOENT) {
                    ::epoll_ctl(epfd_, EPOLL_CTL_ADD, fd, &ev);
                }
            }
        }

        void remove(socket_t fd) override {
            ::epoll_ctl(epfd_, EPOLL_CTL_DEL, fd, nullptr);
        }

        int wait(std::chrono::milliseconds timeout) override {
            const int ms = std::min<int>(static_cast<int>(timeout.count()), 3600000);
            const int n = ::epoll_wait(epfd_, events_, max_events, ms);
            nevents_ = std::max(n, 0);
            return nevents_;
        }

        void dispatch() override {
            for (int i = 0; i < nevents_; ++i) {
                const socket_t fd = events_[i].data.fd;
                const uint32_t ev = events_[i].events;
                if (ev & (EPOLLIN | EPOLLRDHUP | EPOLLHUP | EPOLLERR)) {
                    if (auto cb = loop.callback_for(fd, true)) {
                        cb(fd);
                    }
                }
                if (ev & EPOLLOUT) {
                    if (auto cb = loop.callback_for(fd, false)) {
                        cb(fd);
                    }
                }
            }
        }

    private:
        static constexpr int max_events = 1024;
        int epfd_ = -1;
        struct ::epoll_event events_[max_events];
        int nevents_ = 0;
    };
#endif

    // --- KqueueEngine (macOS/BSD) ---

#if defined(__APPLE__) || defined(__FreeBSD__)
    struct KqueueEngine : IoEngine {
        explicit KqueueEngine(EventLoop& l) : IoEngine(l) {
            kq_ = ::kqueue();
            if (kq_ < 0) {
                throw std::runtime_error("kqueue failed");
            }
        }

        ~KqueueEngine() override {
            if (kq_ >= 0) {
                ::close(kq_);
            }
        }

        void add(socket_t fd, const Channel& ch) override {
            modify(fd, ch);
        }

        void modify(socket_t fd, const Channel& ch) override {
            struct ::kevent ev[2];
            int n = 0;

            EV_SET(&ev[n], fd, EVFILT_READ, EV_ADD | EV_CLEAR | (ch.want_read ? EV_ENABLE : EV_DISABLE), 0, 0, nullptr);
            ++n;
            EV_SET(&ev[n], fd, EVFILT_WRITE, EV_ADD | EV_CLEAR | (ch.want_write ? EV_ENABLE : EV_DISABLE), 0, 0, nullptr);
            ++n;

            ::kevent(kq_, ev, n, nullptr, 0, nullptr);
        }

        void remove(socket_t fd) override {
            struct ::kevent ev[2];
            int n = 0;

            EV_SET(&ev[n], fd, EVFILT_READ, EV_DELETE, 0, 0, nullptr);
            ++n;
            EV_SET(&ev[n], fd, EVFILT_WRITE, EV_DELETE, 0, 0, nullptr);
            ++n;

            ::kevent(kq_, ev, n, nullptr, 0, nullptr);
        }

        int wait(std::chrono::milliseconds timeout) override {
            struct ::timespec ts {};
            ts.tv_sec = static_cast<time_t>(timeout.count() / 1000);
            ts.tv_nsec = static_cast<long>((timeout.count() % 1000) * 1000000);

            const int n = ::kevent(kq_, nullptr, 0, events_, max_events, &ts);
            nevents_ = std::max(n, 0);
            return nevents_;
        }

        void dispatch() override {
            for (int i = 0; i < nevents_; ++i) {
                const socket_t fd = static_cast<socket_t>(events_[i].ident);
                const short filter = events_[i].filter;
                if (filter == EVFILT_READ) {
                    if (auto cb = loop.callback_for(fd, true)) {
                        cb(fd);
                    }
                }
                if (filter == EVFILT_WRITE) {
                    if (auto cb = loop.callback_for(fd, false)) {
                        cb(fd);
                    }
                }
            }
        }

    private:
        static constexpr int max_events = 1024;
        int kq_ = -1;
        struct ::kevent events_[max_events];
        int nevents_ = 0;
    };
#endif

    // --- compile-time engine selection ---

    using IoEngineImpl =
#if defined(_WIN32)
        IocpEngine;
#elif defined(__linux__) && defined(HV_USE_IO_URING)
        IoUringEngine;
#elif defined(__linux__)
        EpollEngine;
#elif defined(__APPLE__) || defined(__FreeBSD__)
        KqueueEngine;
#else
        SelectEngine;
#endif

    std::unique_ptr<IoEngine> engine_;

    inline static thread_local EventLoop* current_loop_ = nullptr;

    std::atomic_bool running_ {false};
    std::thread::id owner_ {};
    std::mutex mutex_;
    std::unordered_map<socket_t, Channel> channels_;
    std::vector<Task> tasks_;
    std::map<TimerId, Timer> timers_;
    TimerId timer_seq_ = 0;
};

// --- EventLoop inline implementations ---

inline EventLoop::EventLoop()
    : engine_(std::make_unique<IoEngineImpl>(*this)) {}

inline void EventLoop::add(socket_t fd, Channel channel) {
    std::lock_guard lock(mutex_);
    channels_[fd] = std::move(channel);
    engine_->add(fd, channels_[fd]);
}

inline void EventLoop::modify(socket_t fd, bool want_read, bool want_write) {
    std::lock_guard lock(mutex_);
    auto it = channels_.find(fd);
    if (it == channels_.end()) {
        return;
    }
    it->second.want_read = want_read;
    it->second.want_write = want_write;
    engine_->modify(fd, it->second);
}

inline void EventLoop::remove(socket_t fd, bool close_fd) {
    IoCallback close_cb;
    {
        std::lock_guard lock(mutex_);
        auto it = channels_.find(fd);
        if (it != channels_.end()) {
            close_cb = std::move(it->second.close);
            channels_.erase(it);
        }
    }
    engine_->remove(fd);
    if (close_fd) {
        close_socket(fd);
    }
    if (close_cb) {
        close_cb(fd);
    }
}

inline void EventLoop::run() {
    ensure_socket_runtime();
    running_.store(true);
    owner_ = std::this_thread::get_id();
    current_loop_ = this;

    while (running_.load()) {
        drain_tasks();
        run_due_timers();

        auto timeout = compute_timeout();
        const int ready = engine_->wait(timeout);
        if (ready <= 0) {
            continue;
        }
        // dispatch under lock to avoid races with remove/add
        engine_->dispatch();
    }

    drain_tasks();
    current_loop_ = nullptr;
}

class EventLoopThread {
public:
    EventLoopThread() = default;
    ~EventLoopThread() { stop(); }

    EventLoop& loop() { return loop_; }

    void start() {
        if (thread_.joinable()) {
            return;
        }
        thread_ = std::thread([this] { loop_.run(); });
    }

    void stop() {
        loop_.stop();
        if (thread_.joinable()) {
            thread_.join();
        }
    }

private:
    EventLoop loop_;
    std::thread thread_;
};

class EventLoopThreadPool {
public:
    EventLoopThreadPool() = default;
    ~EventLoopThreadPool() { stop(); }

    void start(size_t threads) {
        if (!workers_.empty()) {
            return;
        }
        workers_.reserve(std::max<size_t>(1, threads));
        for (size_t i = 0; i < std::max<size_t>(1, threads); ++i) {
            auto worker = std::make_unique<EventLoopThread>();
            worker->start();
            workers_.push_back(std::move(worker));
        }
    }

    void stop() {
        for (auto& worker : workers_) {
            worker->stop();
        }
        workers_.clear();
    }

    EventLoop& next_loop() {
        const auto idx = next_.fetch_add(1);
        return workers_.at(idx % workers_.size())->loop();
    }

    size_t size() const { return workers_.size(); }

private:
    std::vector<std::unique_ptr<EventLoopThread>> workers_;
    std::atomic_size_t next_ {0};
};

} // namespace hv