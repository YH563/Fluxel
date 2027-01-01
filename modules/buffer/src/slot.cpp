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
        // 拷贝仅共享槽位并增引用计数。 Copy shares slot and bumps refcount only.
        if (record_ != nullptr) {
            record_->ref_count.fetch_add(1, std::memory_order_relaxed);
        }
    }

    Slot& Slot::operator=(const Slot& other) noexcept
    {
        if (this != &other) {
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
            release();
            pool_ = std::exchange(other.pool_, nullptr);
            record_ = std::exchange(other.record_, nullptr);
        }
        return *this;
    }

    // record_ 非空即持有引用，空布局也有效。 Non-null record_ = ref held (empty layout too).
    bool Slot::valid() const noexcept { return record_ != nullptr; }

    SlotId Slot::id() const noexcept { return record_ != nullptr ? record_->id : SlotId{}; }

    LayoutId Slot::layout_id() const noexcept
    {
        return record_ != nullptr ? record_->layout_id : LayoutId{};
    }

    const memory::Layout& Slot::layout() const
    {
        if (record_ == nullptr || pool_ == nullptr) {
            throw common::Error("Slot::layout: invalid slot handle");
        }
        return pool_->layout(record_->layout_id);
    }

    void* Slot::data() noexcept { return record_ != nullptr ? record_->storage.data() : nullptr; }

    const void* Slot::data() const noexcept
    {
        return record_ != nullptr ? record_->storage.data() : nullptr;
    }

    memory::ByteSpan Slot::bytes() noexcept
    {
        return record_ != nullptr ? record_->storage : memory::ByteSpan{};
    }

    memory::ConstByteSpan Slot::bytes() const noexcept
    {
        return record_ != nullptr ? memory::ConstByteSpan(record_->storage)
                                  : memory::ConstByteSpan{};
    }

    std::size_t Slot::size() const noexcept
    {
        return record_ != nullptr ? record_->storage.size() : 0;
    }

    std::size_t Slot::alignment() const noexcept
    {
        return record_ != nullptr ? record_->alignment : 0;
    }

    bool Slot::has_key() const noexcept { return record_ != nullptr && record_->key_bound; }

    common::DataKey Slot::key() const noexcept
    {
        return record_ != nullptr ? record_->key : common::DataKey{};
    }

    void Slot::bind_key(common::DataKey key)
    {
        if (record_ == nullptr || pool_ == nullptr) {
            throw common::Error("Slot::bind_key: invalid slot handle");
        }
        if (record_->key_bound) {
            throw common::Error("Slot::bind_key: key already bound");
        }
        record_->key = key;
        record_->key_bound = true;
    }

    void Slot::release() noexcept
    {
        if (record_ == nullptr || pool_ == nullptr) {
            return;
        }
        // 先清空句柄再减引用，最后引用归还槽位。 Clear handle, drop ref; last ref returns slot.
        SlotPool* pool = std::exchange(pool_, nullptr);
        detail::SlotRecord* record = std::exchange(record_, nullptr);
        const LayoutId layout_id = record->layout_id;
        const SlotId id = record->id;
        if (record->ref_count.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            pool->release_slot(layout_id, id);
        }
    }

} // namespace fluxel::buffer
