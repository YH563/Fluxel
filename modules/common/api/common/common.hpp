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

    /**
     * @brief Fluxel 公共异常类型；所有显式校验/资源错误统一抛出该异常。
     *        Fluxel common exception type; all explicit validation/resource errors throw it.
     */
    class Error : public std::runtime_error
    {
    public:
        /**
         * @brief 构造带消息的 Fluxel 错误。
         *        Construct a Fluxel error with a message.
         * @param message 错误描述。
         *                Error description.
         */
        explicit Error(const std::string& message);
    };

    /**
     * @brief 有界队列满时的溢出策略。
     *        Overflow policy used when a bounded queue is full.
     */
    enum class DropPolicy : std::uint8_t
    {
        Block, ///< 阻塞提交线程，直到有空位或队列关闭。 Block the pushing thread until space is
               ///< available or the queue is closed.
        DropNewest, ///< 拒绝新到的条目。 Reject the newly arriving item.
        DropOldest ///< 淘汰最旧的已入队条目，接受新条目。 Evict the oldest queued item and accept
                   ///< the new one.
    };

    /**
     * @brief 固定容量环形缓冲（无同步、无溢出策略的纯容器）。
     *        Fixed-capacity ring buffer (a pure container with no synchronization or overflow
     *        policy).
     *
     * 构造期一次性预分配 capacity 个元素槽位；T 需可默认构造、可移动赋值且
     * 移动赋值不抛。push_back/pop_front 在满/空时返回 false，不进行覆盖或丢弃。
     * 不持有锁和条件变量，供 BoundedQueue 或流式环形缓冲区复用。
     * Preallocates `capacity` element slots once at construction; T must be default-constructible
     * and nothrow move-assignable. push_back/pop_front return false when full/empty without
     * overwriting or dropping. Holds no locks or condition variables; reusable by BoundedQueue
     * or streaming ring buffers.
     */
    template <typename T> class RingBuffer
    {
        static_assert(std::is_default_constructible_v<T>,
                      "RingBuffer<T> requires default-constructible T");
        static_assert(std::is_nothrow_move_assignable_v<T>,
                      "RingBuffer<T> requires nothrow move-assignable T");

    public:
        /**
         * @brief 构造固定容量环形缓冲。
         *        Construct a fixed-capacity ring buffer.
         * @param capacity 槽位数量，必须 > 0。
         *                 Number of slots; must be > 0.
         * @throws Error capacity 为 0 或容量/元素大小溢出。
         *               capacity is 0 or capacity/element size overflows.
         */
        explicit RingBuffer(std::size_t capacity) : ring_(validated_capacity(capacity)) {}

        /**
         * @brief 销毁环形缓冲；剩余元素随存储析构。
         *        Destroy the ring buffer; remaining elements are destroyed with the storage.
         */
        ~RingBuffer() = default;

        /**
         * @brief 禁止拷贝：环形缓冲独占存储与游标。
         *        Copying is disabled: the ring buffer exclusively owns its storage and cursors.
         */
        RingBuffer(const RingBuffer&) = delete;
        RingBuffer& operator=(const RingBuffer&) = delete;
        /**
         * @brief 禁止移动：游标与存储绑定，地址需稳定。
         *        Moving is disabled: cursors are bound to storage and addresses must stay stable.
         */
        RingBuffer(RingBuffer&&) = delete;
        RingBuffer& operator=(RingBuffer&&) = delete;

        /** @brief 返回容量。 Return the capacity. */
        std::size_t capacity() const noexcept { return ring_.size(); }
        /** @brief 返回当前元素数量。 Return the current element count. */
        std::size_t size() const noexcept { return count_; }
        /** @brief 是否为空。 Whether the buffer is empty. */
        bool empty() const noexcept { return count_ == 0; }
        /** @brief 是否已满。 Whether the buffer is full. */
        bool full() const noexcept { return count_ == ring_.size(); }

        /**
         * @brief 从队尾压入一个元素。
         *        Push one element at the back.
         * @param item 待入队元素；成功时移走。
         *             Element to enqueue; moved from on success.
         * @return 成功返回 true；已满返回 false 且不移动 item。
         *         true on success; false when full, leaving item untouched.
         */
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

        /**
         * @brief 弹出队头元素。
         *        Pop the front element.
         * @param out 成功时接收移出的元素。
         *            Receives the moved-out element on success.
         * @return 成功返回 true；为空返回 false。
         *         true on success; false when empty.
         */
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

        /**
         * @brief 返回队头元素引用；空队列时行为未定义。
         *        Return a reference to the front element; undefined when empty.
         */
        T& front() noexcept { return ring_[head_]; }
        /**
         * @brief 返回队头只读引用；空队列时行为未定义。
         *        Return a const reference to the front element; undefined when empty.
         */
        const T& front() const noexcept { return ring_[head_]; }

        /**
         * @brief 清空所有元素（保留容量与槽位）。
         *        Clear all elements (capacity and slots are preserved).
         */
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

        std::vector<T> ring_; ///< 固定容量存储，构造期一次分配。 Fixed-capacity storage allocated
                              ///< once at construction.
        std::size_t head_ = 0; ///< 队头下标。 Index of the front.
        std::size_t tail_ = 0; ///< 队尾下标（下一个写入位置）。 Index of the back (next write).
        std::size_t count_ = 0; ///< 当前元素数量。 Current element count.
    };

    /**
     * @brief 通用有界队列的入队结果。
     *        Result of pushing into a generic bounded queue.
     */
    template <typename T> struct BoundedQueuePushOutcome
    {
        bool accepted = false; ///< 新条目是否成功进入队列。 Whether the new item entered.
        bool evicted = false; ///< 是否淘汰了旧条目（仅 DropOldest）。 Whether an old item
                              ///< was evicted (DropOldest only).
        std::optional<T> evicted_item{}; ///< evicted 为 true 时保存被淘汰的旧条目。 Holds the
                                         ///< evicted item when evicted is true.
    };

    /**
     * @brief 通用有界队列的统计快照。
     *        Statistics snapshot of a generic bounded queue.
     */
    struct BoundedQueueStats
    {
        std::size_t capacity = 0;       ///< 队列容量上限。 Queue capacity limit.
        std::size_t depth = 0;          ///< 当前队列深度。 Current queue depth.
        std::size_t peak_depth = 0;     ///< 历史峰值深度。 Historical peak depth.
        std::uint64_t total_pushes = 0; ///< 成功进入队列的次数。 Successful enqueue count.
        std::uint64_t total_pops = 0;   ///< 出队次数。 Dequeue count.
        std::uint64_t dropped_newest = 0; ///< DropNewest 拒绝新条目的次数。 DropNewest rejections.
        std::uint64_t dropped_oldest = 0; ///< DropOldest 淘汰旧条目的次数。 DropOldest evictions.
        std::uint64_t blocked_pushes = 0; ///< Block 策略下实际进入等待的提交次数。 Pushes that
                                          ///< actually waited under the Block policy.
        std::uint64_t total_wait_ns = 0; ///< 条目从入队到出队的累计等待时间（纳秒）。 Total
                                         ///< enqueue-to-dequeue wait time in nanoseconds.
        std::uint64_t max_wait_ns = 0; ///< 单条目最大等待时间（纳秒）。 Maximum wait time of a
                                       ///< single item in nanoseconds.
    };

    /**
     * @brief 多生产者单消费者有界 FIFO 队列模板。
     *        Multi-producer single-consumer bounded FIFO queue template.
     *
     * 基于固定容量 RingBuffer 与互斥量/条件变量实现；构造期预分配，稳态不产生
     * 堆分配。语义与 DropPolicy 一致：Block 在 push/push_for 时阻塞提交线程；
     * DropNewest 拒绝新条目；DropOldest 淘汰队头最旧条目并通过
     * BoundedQueuePushOutcome::evicted_item 交还调用方。
     * Built on a fixed-capacity RingBuffer with a mutex and condition variables; preallocated at
     * construction with no heap allocation in steady state. Semantics follow DropPolicy: Block
     * blocks the pusher in push/push_for; DropNewest rejects new items; DropOldest evicts the
     * oldest front item and returns it via BoundedQueuePushOutcome::evicted_item.
     *
     * 若元素类型 T 具有可赋值的 `enqueued_at`（steady_clock::time_point）字段，
     * 条目真正入队时会被自动打点；等待时间由队列内部的条目时间戳计算。
     * 被拒绝时入参保持原样，被接受/淘汰时移走入参。
     * If item type T has an assignable `enqueued_at` (steady_clock::time_point) field, it is
     * stamped automatically on actual enqueue; wait time is computed from the queue's internal
     * item timestamp. On rejection the argument is left unchanged; on acceptance/eviction it is
     * moved from.
     */
    template <typename T> class BoundedQueue
    {
        static_assert(std::is_default_constructible_v<T>,
                      "BoundedQueue<T> requires default-constructible T");
        static_assert(std::is_nothrow_move_assignable_v<T>,
                      "BoundedQueue<T> requires nothrow move-assignable T");

    public:
        /**
         * @brief 构造固定容量的有界队列。
         *        Construct a fixed-capacity bounded queue.
         * @param capacity 容量上限，必须 > 0。
         *                 Capacity limit; must be > 0.
         * @param policy 队列满时的溢出策略。
         *               Overflow policy when the queue is full.
         * @throws Error capacity 为 0 或容量/元素大小溢出。
         *               capacity is 0 or capacity/element size overflows.
         */
        BoundedQueue(std::size_t capacity, DropPolicy policy) : policy_(policy), ring_(capacity)
        {
            stats_.capacity = capacity;
        }

        /**
         * @brief 销毁队列；剩余元素析构释放其资源。
         *        Destroy the queue; remaining elements are destroyed to release their resources.
         */
        ~BoundedQueue() = default;

        BoundedQueue(const BoundedQueue&) = delete;
        BoundedQueue& operator=(const BoundedQueue&) = delete;
        BoundedQueue(BoundedQueue&&) = delete;
        BoundedQueue& operator=(BoundedQueue&&) = delete;

        /**
         * @brief 按策略入队；Block 策略下队列满时可能阻塞当前线程。
         *        Enqueue according to policy; under Block, may block the current thread when full.
         */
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

        /**
         * @brief 非阻塞入队：即使 policy==Block，队列满也立即返回拒绝。
         *        Non-blocking enqueue: even with policy==Block, returns rejection immediately when
         *        full.
         */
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

        /**
         * @brief Block 策略带超时的入队；DropNewest/DropOldest 行为与 push 相同且不等待。
         *        Timed enqueue for the Block policy; DropNewest/DropOldest behave as in push
         *        without waiting.
         */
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

        /**
         * @brief 非阻塞出队；队列为空返回 false。
         *        Non-blocking dequeue; returns false when the queue is empty.
         */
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

        /**
         * @brief 等待出队；队列关闭且排空后返回 false。
         *        Wait to dequeue; returns false once closed and drained.
         */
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

        /**
         * @brief 关闭队列：拒绝后续入队，唤醒所有等待者；已入队条目仍可排空。
         *        Close the queue: reject further pushes and wake all waiters; queued items can
         * still be drained.
         */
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

        /** @brief 返回统计快照。 Return a statistics snapshot. */
        BoundedQueueStats stats() const noexcept
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return stats_;
        }

        /** @brief 返回当前队列深度。 Return the current queue depth. */
        std::size_t size() const noexcept
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return ring_.size();
        }

        /** @brief 返回队列容量。 Return the queue capacity. */
        std::size_t capacity() const noexcept { return ring_.capacity(); }

        /** @brief 队列是否已关闭。 Whether the queue is closed. */
        bool closed() const noexcept
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return closed_;
        }

    private:
        /**
         * @brief 环形缓冲槽位：元素本体与内部入队时间戳分开保存，便于泛型统计等待时间。
         *        Ring buffer slot: stores the element and internal enqueue timestamp separately
         *        for generic wait-time statistics.
         */
        struct Entry
        {
            T item{};                                            ///< 队列元素。 Queue element.
            std::chrono::steady_clock::time_point enqueued_at{}; ///< 入队时刻。 Enqueue time.
        };

        // 若元素类型提供 enqueued_at 字段，则在真正入队时自动打点。
        // If the element type provides an enqueued_at field, stamp it automatically on actual
        // enqueue.
        template <typename U>
        static void stamp_enqueued_at(U& item, std::chrono::steady_clock::time_point now)
        {
            if constexpr (requires(U & value, std::chrono::steady_clock::time_point time) {
                              value.enqueued_at = time;
                          }) {
                item.enqueued_at = now;
            }
        }

        // 在持有 mutex_ 且确认队列未关闭时按策略入队；Block 满位由调用方提前等待。
        // Enqueue according to policy while holding mutex_ and after confirming the queue is open;
        // for Block, the caller waits for free space beforehand.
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
                        // 调用方应在等待到空位后再入队；防御性拒绝。
                        // Callers should wait for free space before enqueueing; defensive
                        // rejection.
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

        // 在持有 mutex_ 且队列非空时弹出队头，并累计条目等待时间。
        // Pop the front while holding mutex_ with a non-empty queue, accumulating item wait time.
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

        DropPolicy policy_ = DropPolicy::Block; ///< 溢出策略；构造后不变。 Overflow policy; fixed
                                                ///< after construction.
        RingBuffer<Entry> ring_;   ///< 固定容量环形存储。 Fixed-capacity ring storage.
        mutable std::mutex mutex_; ///< 保护队列状态与统计。 Protects queue state and
                                   ///< statistics.
        std::condition_variable not_empty_; ///< 消费者等待队列非空。 Consumers wait for a
                                            ///< non-empty queue.
        std::condition_variable not_full_; ///< Block 生产者等待队列有空位。 Block producers
                                           ///< wait for free space.
        bool closed_ = false;       ///< 是否已关闭。 Whether the queue is closed.
        BoundedQueueStats stats_{}; ///< 统计快照。 Statistics snapshot.
    };

} // namespace fluxel::common
