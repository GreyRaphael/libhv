#pragma once

#include "socket.hpp"

#include <algorithm>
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

#if defined(__linux__)
#include <sys/epoll.h>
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

            EV_SET(&ev[n], fd, EVFILT_READ, EV_ADD | EV_CLEAR, 0, 0, nullptr);
            ++n;
            EV_SET(&ev[n], fd, EVFILT_WRITE, EV_ADD | EV_CLEAR, 0, 0, nullptr);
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
#if defined(__linux__)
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