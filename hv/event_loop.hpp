#pragma once

#include "socket.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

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

    EventLoop() = default;
    ~EventLoop() { stop(); }

    EventLoop(const EventLoop&) = delete;
    EventLoop& operator=(const EventLoop&) = delete;

    static EventLoop* current() { return current_loop_; }

    void add(socket_t fd, Channel channel) {
        std::lock_guard lock(mutex_);
#if defined(_WIN32)
        if (channels_.size() >= FD_SETSIZE) {
            throw std::runtime_error("Exceeded FD_SETSIZE on Windows");
        }
#else
        if (fd >= FD_SETSIZE) {
            throw std::runtime_error("fd exceeds FD_SETSIZE");
        }
#endif
        channels_[fd] = std::move(channel);
    }

    void modify(socket_t fd, bool want_read, bool want_write) {
        std::lock_guard lock(mutex_);
        auto it = channels_.find(fd);
        if (it != channels_.end()) {
            it->second.want_read = want_read;
            it->second.want_write = want_write;
        }
    }

    void remove(socket_t fd, bool close_fd = false) {
        IoCallback close_cb;
        {
            std::lock_guard lock(mutex_);
            auto it = channels_.find(fd);
            if (it != channels_.end()) {
                close_cb = std::move(it->second.close);
                channels_.erase(it);
            }
        }
        if (close_fd) {
            close_socket(fd);
        }
        if (close_cb) {
            close_cb(fd);
        }
    }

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

    void run() {
        ensure_socket_runtime();
        running_.store(true);
        owner_ = std::this_thread::get_id();
        current_loop_ = this;

        while (running_.load()) {
            drain_tasks();
            run_due_timers();

            fd_set rfds;
            fd_set wfds;
            FD_ZERO(&rfds);
            FD_ZERO(&wfds);
            socket_t max_fd = 0;
            std::vector<socket_t> read_fds;
            std::vector<socket_t> write_fds;
            auto timeout = compute_timeout();

            {
                std::lock_guard lock(mutex_);
                for (const auto& [fd, ch] : channels_) {
                    if (fd == invalid_socket) {
                        continue;
                    }
                    if (ch.want_read) {
                        FD_SET(fd, &rfds);
                        read_fds.push_back(fd);
                    }
                    if (ch.want_write) {
                        FD_SET(fd, &wfds);
                        write_fds.push_back(fd);
                    }
                    if (fd > max_fd) {
                        max_fd = fd;
                    }
                }
            }

            if (read_fds.empty() && write_fds.empty()) {
                std::this_thread::sleep_for(timeout);
                continue;
            }

            timeval tv {};
            tv.tv_sec = static_cast<long>(timeout.count() / 1000);
            tv.tv_usec = static_cast<long>((timeout.count() % 1000) * 1000);

            const int ready = ::select(static_cast<int>(max_fd + 1), &rfds, &wfds, nullptr, &tv);
            if (ready <= 0) {
                continue;
            }

            for (socket_t fd : read_fds) {
                if (FD_ISSET(fd, &rfds)) {
                    if (auto cb = callback_for(fd, true)) {
                        cb(fd);
                    }
                }
            }
            for (socket_t fd : write_fds) {
                if (FD_ISSET(fd, &wfds)) {
                    if (auto cb = callback_for(fd, false)) {
                        cb(fd);
                    }
                }
            }
        }

        drain_tasks();
        current_loop_ = nullptr;
    }

    void stop() {
        running_.store(false);
    }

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

    IoCallback callback_for(socket_t fd, bool read) {
        std::lock_guard lock(mutex_);
        auto it = channels_.find(fd);
        if (it == channels_.end()) {
            return {};
        }
        return read ? it->second.read : it->second.write;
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

    inline static thread_local EventLoop* current_loop_ = nullptr;

    std::atomic_bool running_ {false};
    std::thread::id owner_ {};
    std::mutex mutex_;
    std::unordered_map<socket_t, Channel> channels_;
    std::vector<Task> tasks_;
    std::map<TimerId, Timer> timers_;
    TimerId timer_seq_ = 0;
};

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
