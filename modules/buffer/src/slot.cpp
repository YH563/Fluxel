#include "buffer/buffer.hpp"
#include "buffer/detail/buffer_state.hpp"

#include <atomic>
#include <utility>

namespace fluxel::buffer {

    Slot::Slot() noexcept = default;

    Slot::Slot(SlotPool* pool, detail::SlotRecord* record) noexcept : pool_(pool), record_(record)
    {
    }

    Slot::~Slot() { release(); }

    Slot::Slot(const Slot& other) noexcept : pool_(other.pool_), record_(other.record_)
    {
        // 拷贝只增加同一槽位的引用计数，不复制存储区数据也不申请新槽位。
        // Copying only increments the reference count of the same slot; it copies no storage data
        // and acquires no new slot.
        if (record_ != nullptr) {
            record_->ref_count.fetch_add(1, std::memory_order_relaxed);
        }
    }

    Slot& Slot::operator=(const Slot& other) noexcept
    {
        if (this != &other) {
            // 先释放当前引用，再共享 other 的槽位。
            // Release the current reference first, then share other's slot.
            release();
            pool_ = other.pool_;
            record_ = other.record_;
            if (record_ != nullptr) {
                record_->ref_count.fetch_add(1, std::memory_order_relaxed);
            }
        }
        return *this;
    }

    Slot::Slot(Slot&& other) noexcept
        : pool_(std::exchange(other.pool_, nullptr)), record_(std::exchange(other.record_, nullptr))
    {
    }

    Slot& Slot::operator=(Slot&& other) noexcept
    {
        if (this != &other) {
            // 覆盖前先释放当前引用；移动只转移引用，不改变引用计数。
            // Release the current reference before overwriting; moving only transfers the
            // reference and does not change the refcount.
            release();
            pool_ = std::exchange(other.pool_, nullptr);
            record_ = std::exchange(other.record_, nullptr);
        }
        return *this;
    }

    // record_ 非空即持有槽位引用；空布局槽位同样通过 record_ 标记有效。
    // A non-null record_ means a slot reference is held; empty-layout slots are also marked valid
    // via record_.
    bool Slot::valid() const noexcept { return record_ != nullptr; }

    SlotId Slot::id() const noexcept { return record_ != nullptr ? record_->id : SlotId{}; }

    SlotClassId Slot::class_id() const noexcept
    {
        return record_ != nullptr ? record_->class_id : SlotClassId{};
    }

    const memory::SlotLayout& Slot::layout() const
    {
        if (record_ == nullptr || pool_ == nullptr) {
            throw common::Error("Slot::layout: invalid slot handle");
        }
        return pool_->layout(record_->class_id);
    }

    void* Slot::data() noexcept { return record_ != nullptr ? record_->workspace.data() : nullptr; }

    const void* Slot::data() const noexcept
    {
        return record_ != nullptr ? record_->workspace.data() : nullptr;
    }

    memory::ByteSpan Slot::bytes() noexcept
    {
        return record_ != nullptr ? record_->workspace : memory::ByteSpan{};
    }

    memory::ConstByteSpan Slot::bytes() const noexcept
    {
        return record_ != nullptr ? memory::ConstByteSpan(record_->workspace)
                                  : memory::ConstByteSpan{};
    }

    std::size_t Slot::size() const noexcept
    {
        return record_ != nullptr ? record_->workspace.size() : 0;
    }

    std::size_t Slot::alignment() const noexcept
    {
        return record_ != nullptr ? record_->alignment : 0;
    }

    void Slot::release() noexcept
    {
        if (record_ == nullptr || pool_ == nullptr) {
            return;
        }
        // 先清空本地句柄，再递减共享引用；只有最后一个引用负责归还槽位。
        // Clear the local handle first, then decrement the shared reference; only the last
        // reference returns the slot.
        SlotPool* pool = std::exchange(pool_, nullptr);
        detail::SlotRecord* record = std::exchange(record_, nullptr);
        const SlotClassId class_id = record->class_id;
        const SlotId id = record->id;
        if (record->ref_count.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            pool->release_slot(class_id, id);
        }
    }

} // namespace fluxel::buffer
