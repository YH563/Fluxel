#pragma once

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

namespace fluxel::common {

    /// Fluxel 公共异常类型；显式校验与资源错误统一抛出。 Fluxel common exception for
    /// validation/resource errors.
    class Error : public std::runtime_error
    {
    public:
        /// 以错误消息构造。 Construct with an error message.
        explicit Error(const std::string& message);
    };

    /// 数据版本身份；仅相等语义，不表示顺序。 Data version identity; equality only, no ordering.
    struct DataKey
    {
        std::uint64_t value = 0;

        bool operator==(const DataKey&) const noexcept = default;
    };

    /// DataKey 哈希。 DataKey hash.
    struct DataKeyHash
    {
        std::size_t operator()(const DataKey& key) const noexcept
        {
            std::uint64_t x = key.value + 0x9e3779b97f4a7c15ULL;
            x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
            x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
            x ^= x >> 31;
            return static_cast<std::size_t>(x);
        }
    };

    /// 有界队列满时的溢出策略。 Overflow policy when a bounded queue is full.
    enum class DropPolicy : std::uint8_t
    {
        Block, ///< 阻塞提交线程直至有空位或队列关闭。 Block until space is available or closed.
        DropNewest, ///< 拒绝新条目。 Reject the newly arriving item.
        DropOldest ///< 淘汰最旧条目并接受新条目。 Evict the oldest item and accept the new one.
    };

    /// 固定容量环形缓冲；满/空时 push/pop 返回 false。
    /// Fixed-capacity ring buffer; push/pop return false when full/empty.
    template <typename T> class RingBuffer
    {
        static_assert(std::is_default_constructible_v<T>,
                      "RingBuffer<T> requires default-constructible T");
        static_assert(std::is_nothrow_move_assignable_v<T>,
                      "RingBuffer<T> requires nothrow move-assignable T");

    public:
        /// 固定容量构造；capacity 须 > 0 且不溢出，否则抛 Error。 Ctor; capacity must be > 0, else
        /// throws Error.
        explicit RingBuffer(std::size_t capacity) : ring_(validated_capacity(capacity)) {}

        ~RingBuffer() = default;

        /// 禁止拷贝：独占存储与游标。 Non-copyable: owns storage and cursors.
        RingBuffer(const RingBuffer&) = delete;
        RingBuffer& operator=(const RingBuffer&) = delete;
        /// 禁止移动：游标绑定存储地址。 Non-movable: cursors bind to storage addresses.
        RingBuffer(RingBuffer&&) = delete;
        RingBuffer& operator=(RingBuffer&&) = delete;

        std::size_t capacity() const noexcept { return ring_.size(); }
        std::size_t size() const noexcept { return count_; }
        bool empty() const noexcept { return count_ == 0; }
        bool full() const noexcept { return count_ == ring_.size(); }

        /// 压入队尾；满时返回 false 且不移动入参。 Push back; false when full, leaving item
        /// untouched.
        bool push_back(T&& item) noexcept
        {
            if (full()) {
                return false;
            }
            ring_[tail_] = std::move(item);
            tail_ = (tail_ + 1) % ring_.size();
            ++count_;
            return true;
        }

        /// 弹出队头；空时返回 false。 Pop front; false when empty.
        bool pop_front(T& out) noexcept
        {
            if (empty()) {
                return false;
            }
            out = std::move(ring_[head_]);
            head_ = (head_ + 1) % ring_.size();
            --count_;
            return true;
        }

        /// 队头引用；空时未定义。 Front reference; undefined when empty.
        T& front() noexcept { return ring_[head_]; }
        /// 队头只读引用；空时未定义。 Const front reference; undefined when empty.
        const T& front() const noexcept { return ring_[head_]; }

        /// 清空元素并保留容量。 Clear elements, preserving capacity.
        void clear() noexcept
        {
            for (std::size_t i = 0; i < count_; ++i) {
                ring_[(head_ + i) % ring_.size()] = T{};
            }
            head_ = 0;
            tail_ = 0;
            count_ = 0;
        }

    private:
        static std::size_t validated_capacity(std::size_t capacity)
        {
            if (capacity == 0) {
                throw Error("RingBuffer: capacity must be > 0");
            }
            if (capacity > std::numeric_limits<std::size_t>::max() / sizeof(T)) {
                throw Error("RingBuffer: capacity overflow");
            }
            return capacity;
        }

        /// 构造期一次性分配的固定存储。 Fixed storage allocated once.
        std::vector<T> ring_;
        std::size_t head_ = 0;
        std::size_t tail_ = 0;
        std::size_t count_ = 0;
    };

    /// 有界队列入队结果。 Result of pushing into a bounded queue.
    template <typename T> struct BoundedQueuePushOutcome
    {
        bool accepted = false;
        bool evicted = false; ///< 仅 DropOldest 时可能为 true。 Only possible under DropOldest.
        std::optional<T> evicted_item{};
    };

    /// 有界队列统计快照。 Statistics snapshot of a bounded queue.
    struct BoundedQueueStats
    {
        std::size_t capacity = 0;
        std::size_t depth = 0;
        std::size_t peak_depth = 0;
        std::uint64_t total_pushes = 0;
        std::uint64_t total_pops = 0;
        std::uint64_t dropped_newest = 0;
        std::uint64_t dropped_oldest = 0;
        std::uint64_t blocked_pushes = 0;
        std::uint64_t total_wait_ns = 0;
        std::uint64_t max_wait_ns = 0;
    };

    /// 多生产者单消费者有界 FIFO；按 DropPolicy 入队，T 含 enqueued_at 时自动打点。
    /// Bounded MPSC FIFO; follows DropPolicy; stamps enqueued_at; moves item only on accept/evict.
    template <typename T> class BoundedQueue
    {
        static_assert(std::is_default_constructible_v<T>,
                      "BoundedQueue<T> requires default-constructible T");
        static_assert(std::is_nothrow_move_assignable_v<T>,
                      "BoundedQueue<T> requires nothrow move-assignable T");

    public:
        /// 固定容量构造；capacity 须 > 0 且不溢出，否则抛 Error。 Fixed capacity; capacity must be
        /// > 0, else throws Error.
        BoundedQueue(std::size_t capacity, DropPolicy policy) : policy_(policy), ring_(capacity)
        {
            stats_.capacity = capacity;
        }

        ~BoundedQueue() = default;

        BoundedQueue(const BoundedQueue&) = delete;
        BoundedQueue& operator=(const BoundedQueue&) = delete;
        BoundedQueue(BoundedQueue&&) = delete;
        BoundedQueue& operator=(BoundedQueue&&) = delete;

        /// 按策略入队；Block 满时可能阻塞。 Enqueue per policy; may block under Block when full.
        BoundedQueuePushOutcome<T> push(T&& item)
        {
            BoundedQueuePushOutcome<T> outcome;
            bool notify_consumer = false;
            {
                std::unique_lock<std::mutex> lock(mutex_);
                if (closed_) {
                    return outcome;
                }
                if (policy_ == DropPolicy::Block && ring_.full()) {
                    ++stats_.blocked_pushes;
                    not_full_.wait(lock, [this] { return closed_ || !ring_.full(); });
                    if (closed_) {
                        return outcome;
                    }
                }
                outcome = enqueue_locked(std::move(item));
                notify_consumer = outcome.accepted;
            }
            if (notify_consumer) {
                not_empty_.notify_one();
            }
            return outcome;
        }

        /// 非阻塞入队；满时直接拒绝（含 Block）。 Non-blocking; rejects when full, even under
        /// Block.
        BoundedQueuePushOutcome<T> try_push(T&& item)
        {
            BoundedQueuePushOutcome<T> outcome;
            bool notify_consumer = false;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                if (closed_) {
                    return outcome;
                }
                if (policy_ == DropPolicy::Block && ring_.full()) {
                    return outcome;
                }
                outcome = enqueue_locked(std::move(item));
                notify_consumer = outcome.accepted;
            }
            if (notify_consumer) {
                not_empty_.notify_one();
            }
            return outcome;
        }

        /// Block 带超时入队；其他策略不等待。 Timed enqueue for Block; other policies do not wait.
        BoundedQueuePushOutcome<T> push_for(T&& item, std::chrono::steady_clock::duration timeout)
        {
            BoundedQueuePushOutcome<T> outcome;
            bool notify_consumer = false;
            {
                std::unique_lock<std::mutex> lock(mutex_);
                if (closed_) {
                    return outcome;
                }
                if (policy_ == DropPolicy::Block && ring_.full()) {
                    ++stats_.blocked_pushes;
                    const bool ready = not_full_.wait_for(
                        lock, timeout, [this] { return closed_ || !ring_.full(); });
                    if (!ready || closed_) {
                        return outcome;
                    }
                }
                outcome = enqueue_locked(std::move(item));
                notify_consumer = outcome.accepted;
            }
            if (notify_consumer) {
                not_empty_.notify_one();
            }
            return outcome;
        }

        /// 非阻塞出队；空时返回 false。 Non-blocking pop; false when empty.
        bool try_pop(T& out) noexcept
        {
            bool popped = false;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                if (ring_.empty()) {
                    return false;
                }
                pop_locked(out);
                popped = true;
            }
            if (popped && policy_ == DropPolicy::Block) {
                not_full_.notify_one();
            }
            return popped;
        }

        /// 阻塞直到队列非空或已关闭（不弹出）。 Blocks until non-empty or closed (no pop).
        void wait_for_item()
        {
            std::unique_lock<std::mutex> lock(mutex_);
            not_empty_.wait(lock, [this] { return !ring_.empty() || closed_; });
        }

        /// 等待出队；关闭且排空后返回 false。 Wait to pop; false once closed and drained.
        bool pop_for(T& out, std::chrono::steady_clock::duration timeout)
        {
            T temp{};
            bool popped = false;
            {
                std::unique_lock<std::mutex> lock(mutex_);
                const bool ready = not_empty_.wait_for(
                    lock, timeout, [this] { return !ring_.empty() || closed_; });
                if (!ready || ring_.empty()) {
                    return false;
                }
                pop_locked(temp);
                popped = true;
            }
            out = std::move(temp);
            if (popped && policy_ == DropPolicy::Block) {
                not_full_.notify_one();
            }
            return true;
        }

        /// 关闭：拒绝入队、唤醒等待者；已入队条目仍可排空。 Close: reject pushes, wake waiters;
        /// drain remaining items.
        void close() noexcept
        {
            {
                std::lock_guard<std::mutex> lock(mutex_);
                if (closed_) {
                    return;
                }
                closed_ = true;
            }
            not_empty_.notify_all();
            not_full_.notify_all();
        }

        BoundedQueueStats stats() const noexcept
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return stats_;
        }

        std::size_t size() const noexcept
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return ring_.size();
        }

        std::size_t capacity() const noexcept { return ring_.capacity(); }

        bool closed() const noexcept
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return closed_;
        }

    private:
        /// 队列槽位：元素与内部入队时间戳分开保存。 Slot: element and internal enqueue timestamp.
        struct Entry
        {
            T item{};
            std::chrono::steady_clock::time_point enqueued_at{};
        };

        // 若元素提供 enqueued_at 字段，真正入队时自动打点。 Auto-stamp enqueued_at if element
        // exposes the field.
        template <typename U>
        static void stamp_enqueued_at(U& item, std::chrono::steady_clock::time_point now)
        {
            if constexpr (requires(U & value, std::chrono::steady_clock::time_point time) {
                              value.enqueued_at = time;
                          }) {
                item.enqueued_at = now;
            }
        }

        // 持有 mutex_ 且队列未关闭时按策略入队；Block 满位由调用方等待。 Enqueue under mutex_ after
        // open check; caller waits for space under Block.
        BoundedQueuePushOutcome<T> enqueue_locked(T&& item)
        {
            BoundedQueuePushOutcome<T> outcome;
            if (ring_.full()) {
                switch (policy_) {
                    case DropPolicy::DropNewest:
                        ++stats_.dropped_newest;
                        return outcome;
                    case DropPolicy::DropOldest: {
                        Entry evicted;
                        if (ring_.pop_front(evicted)) {
                            outcome.evicted = true;
                            outcome.evicted_item = std::move(evicted.item);
                            ++stats_.dropped_oldest;
                        }
                        break;
                    }
                    case DropPolicy::Block:
                        // 调用方应已等到空位，此处防御性拒绝。 Defensive rejection; caller should
                        // have waited for space.
                        return outcome;
                }
            }

            const auto now = std::chrono::steady_clock::now();
            stamp_enqueued_at(item, now);
            Entry entry;
            entry.item = std::move(item);
            entry.enqueued_at = now;
            if (!ring_.push_back(std::move(entry))) {
                return outcome;
            }
            ++stats_.total_pushes;
            stats_.depth = ring_.size();
            stats_.peak_depth = std::max(stats_.peak_depth, stats_.depth);
            outcome.accepted = true;
            return outcome;
        }

        // 持有 mutex_ 且队列非空时弹出队头并累计等待时间。 Pop front under mutex_ and accumulate
        // wait time.
        void pop_locked(T& out)
        {
            Entry entry;
            if (!ring_.pop_front(entry)) {
                return;
            }
            out = std::move(entry.item);
            stats_.depth = ring_.size();
            ++stats_.total_pops;

            const auto now = std::chrono::steady_clock::now();
            const auto wait = now - entry.enqueued_at;
            const auto wait_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(wait).count();
            if (wait_ns > 0) {
                const auto value = static_cast<std::uint64_t>(wait_ns);
                stats_.total_wait_ns += value;
                stats_.max_wait_ns = std::max(stats_.max_wait_ns, value);
            }
        }

        DropPolicy policy_ = DropPolicy::Block; ///< 构造后不变。 Fixed after construction.
        RingBuffer<Entry> ring_;
        mutable std::mutex mutex_;
        std::condition_variable not_empty_;
        std::condition_variable not_full_;
        bool closed_ = false;
        BoundedQueueStats stats_{};
    };

} // namespace fluxel::common
