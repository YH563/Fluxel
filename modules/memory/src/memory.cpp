#include <memory/memory.hpp>

#include <algorithm>
#include <new>
#include <utility>

namespace fluxel::memory {

    namespace {

        constexpr bool is_power_of_two(std::size_t value) noexcept
        {
            return value != 0 && (value & (value - 1)) == 0;
        }

        // 向上取整到 alignment；先检查溢出，避免大布局触发未定义行为。
        std::size_t checked_align_up(std::size_t value, std::size_t alignment)
        {
            if (!is_power_of_two(alignment)) {
                throw common::Error("alignment must be a non-zero power of two");
            }
            const std::size_t max = std::numeric_limits<std::size_t>::max();
            if (value > max - (alignment - 1)) {
                throw common::Error("layout size overflow while aligning");
            }
            return (value + alignment - 1) & ~(alignment - 1);
        }

        std::size_t checked_add(std::size_t lhs, std::size_t rhs)
        {
            const std::size_t max = std::numeric_limits<std::size_t>::max();
            if (lhs > max - rhs) {
                throw common::Error("layout size overflow");
            }
            return lhs + rhs;
        }

        void validate_buffer_spec(const BufferSpec& spec, std::span<const BufferSpec> previous)
        {
            if (spec.name.empty()) {
                throw common::Error("SlotLayout buffer name must not be empty");
            }
            if (spec.bytes == 0) {
                throw common::Error("SlotLayout buffer '" + spec.name + "' must have bytes > 0");
            }
            if (!is_power_of_two(spec.alignment)) {
                throw common::Error("SlotLayout buffer '" + spec.name +
                                    "' alignment must be a non-zero power of two");
            }
            for (const BufferSpec& prior : previous) {
                if (prior.name == spec.name) {
                    throw common::Error("SlotLayout contains duplicate buffer name '" + spec.name +
                                        "'");
                }
            }
        }

        void validate_storage(ConstByteSpan storage, std::size_t required_bytes,
                              std::size_t max_alignment)
        {
            if (storage.size() < required_bytes) {
                throw common::Error(
                    "SlotLayout view: storage is smaller than required layout bytes");
            }
            if (!storage.empty() && max_alignment > 1 &&
                reinterpret_cast<std::uintptr_t>(storage.data()) % max_alignment != 0) {
                throw common::Error(
                    "SlotLayout view: storage is not aligned to layout max alignment");
            }
        }

    } // namespace

    SlotLayout::SlotLayout(std::vector<BufferSpec> buffers) : buffers_(std::move(buffers))
    {
        offsets_.reserve(buffers_.size());
        std::size_t offset = 0;
        std::size_t max_alignment = 1;

        // 逐个按各自 alignment 排布；最终总大小再对齐到最大 alignment。
        for (std::size_t i = 0; i < buffers_.size(); ++i) {
            const BufferSpec& spec = buffers_[i];
            validate_buffer_spec(spec, std::span<const BufferSpec>(buffers_.data(), i));
            offset = checked_align_up(offset, spec.alignment);
            offsets_.push_back(offset);
            offset = checked_add(offset, spec.bytes);
            max_alignment = std::max(max_alignment, spec.alignment);
        }

        max_alignment_ = max_alignment;
        required_bytes_ = checked_align_up(offset, max_alignment_);
    }

    std::optional<std::size_t> SlotLayout::index_of(std::string_view name) const noexcept
    {
        for (std::size_t i = 0; i < buffers_.size(); ++i) {
            if (buffers_[i].name == name) {
                return i;
            }
        }
        return std::nullopt;
    }

    std::size_t SlotLayout::offset_of(std::size_t index) const
    {
        if (index >= offsets_.size()) {
            throw common::Error("SlotLayout buffer index out of range");
        }
        return offsets_[index];
    }

    std::size_t SlotLayout::offset_of(std::string_view name) const
    {
        const std::optional<std::size_t> index = index_of(name);
        if (!index.has_value()) {
            throw common::Error("SlotLayout buffer not found: " + std::string(name));
        }
        return offsets_[*index];
    }

    ByteSpan SlotLayout::view(ByteSpan storage, std::size_t index) const
    {
        // 复用 const 版本的校验和切片，再安全地转回可写视图。
        const ConstByteSpan const_storage = storage;
        const ConstByteSpan result = view(const_storage, index);
        return ByteSpan(const_cast<std::byte*>(result.data()), result.size());
    }

    ConstByteSpan SlotLayout::view(ConstByteSpan storage, std::size_t index) const
    {
        if (index >= buffers_.size()) {
            throw common::Error("SlotLayout view: buffer index out of range");
        }
        validate_storage(storage, required_bytes_, max_alignment_);
        return storage.subspan(offsets_[index], buffers_[index].bytes);
    }

    ByteSpan SlotLayout::view(ByteSpan storage, std::string_view name) const
    {
        const std::optional<std::size_t> index = index_of(name);
        if (!index.has_value()) {
            throw common::Error("SlotLayout view: buffer not found: " + std::string(name));
        }
        return view(storage, *index);
    }

    ConstByteSpan SlotLayout::view(ConstByteSpan storage, std::string_view name) const
    {
        const std::optional<std::size_t> index = index_of(name);
        if (!index.has_value()) {
            throw common::Error("SlotLayout view: buffer not found: " + std::string(name));
        }
        return view(storage, *index);
    }

    MemoryReservation::MemoryReservation(MemoryPool* pool, void* data, std::size_t size,
                                         std::size_t alignment) noexcept
        : pool_(pool), data_(data), size_(size), alignment_(alignment)
    {
    }

    MemoryReservation::~MemoryReservation() { reset(); }

    MemoryReservation::MemoryReservation(MemoryReservation&& other) noexcept
        : pool_(other.pool_), data_(other.data_), size_(other.size_), alignment_(other.alignment_)
    {
        other.pool_ = nullptr;
        other.data_ = nullptr;
        other.size_ = 0;
        other.alignment_ = 0;
    }

    MemoryReservation& MemoryReservation::operator=(MemoryReservation&& other) noexcept
    {
        if (this != &other) {
            reset();
            pool_ = other.pool_;
            data_ = other.data_;
            size_ = other.size_;
            alignment_ = other.alignment_;
            other.pool_ = nullptr;
            other.data_ = nullptr;
            other.size_ = 0;
            other.alignment_ = 0;
        }
        return *this;
    }

    void MemoryReservation::reset() noexcept
    {
        if (pool_ != nullptr && data_ != nullptr) {
            pool_->release(data_, size_, alignment_);
        }
        pool_ = nullptr;
        data_ = nullptr;
        size_ = 0;
        alignment_ = 0;
    }

    MemoryReservation MemoryPool::reserve(std::size_t bytes, std::size_t alignment)
    {
        if (bytes == 0) {
            throw common::Error("MemoryPool::reserve: bytes must be > 0");
        }
        if (!is_power_of_two(alignment)) {
            throw common::Error("MemoryPool::reserve: alignment must be a non-zero power of two");
        }

        void* ptr = allocate(bytes, alignment);
        if (ptr == nullptr) {
            throw common::Error("MemoryPool::reserve: allocate returned null");
        }

        // 成功分配后再更新统计，保证失败路径不污染计数。
        {
            std::lock_guard<std::mutex> lock(stats_mutex_);
            ++stats_.active_reservations;
            stats_.active_bytes += bytes;
            stats_.peak_active_bytes = std::max(stats_.peak_active_bytes, stats_.active_bytes);
            ++stats_.total_reservations;
        }
        return MemoryReservation(this, ptr, bytes, alignment);
    }

    void MemoryPool::release(void* ptr, std::size_t bytes, std::size_t alignment) noexcept
    {
        if (ptr == nullptr) {
            return;
        }
        // 先归还底层块，再扣减 active 统计；guard 避免异常重复释放导致下溢。
        deallocate(ptr, bytes, alignment);
        std::lock_guard<std::mutex> lock(stats_mutex_);
        if (stats_.active_reservations > 0) {
            --stats_.active_reservations;
        }
        if (stats_.active_bytes >= bytes) {
            stats_.active_bytes -= bytes;
        }
    }

    MemoryPoolStats MemoryPool::stats() const noexcept
    {
        std::lock_guard<std::mutex> lock(stats_mutex_);
        return stats_;
    }

    void MemoryPool::record_backend_allocation() noexcept
    {
        std::lock_guard<std::mutex> lock(stats_mutex_);
        ++stats_.backend_allocations;
    }

    void MemoryPool::record_block_reuse() noexcept
    {
        std::lock_guard<std::mutex> lock(stats_mutex_);
        ++stats_.reused_blocks;
    }

    HostMemoryPool::~HostMemoryPool()
    {
        for (const FreeBlock& block : free_blocks_) {
            ::operator delete (block.ptr, std::align_val_t{block.alignment});
        }
    }

    void* HostMemoryPool::allocate(std::size_t bytes, std::size_t alignment)
    {
        // 优先复用同 (bytes, alignment) 的缓存块，避免重复系统分配。
        {
            std::lock_guard<std::mutex> lock(mutex_);
            for (auto it = free_blocks_.begin(); it != free_blocks_.end(); ++it) {
                if (it->bytes == bytes && it->alignment == alignment) {
                    void* ptr = it->ptr;
                    free_blocks_.erase(it);
                    record_block_reuse();
                    return ptr;
                }
            }
        }

        // 无可用缓存时走对齐 operator new，并记录新分配次数。
        void* ptr = ::operator new (bytes, std::align_val_t{alignment});
        record_backend_allocation();
        return ptr;
    }

    void HostMemoryPool::deallocate(void* ptr, std::size_t bytes, std::size_t alignment) noexcept
    {
        if (ptr == nullptr) {
            return;
        }
        // 归还块进入缓存列表，推迟到后续同形状请求或池析构再真正释放。
        std::lock_guard<std::mutex> lock(mutex_);
        free_blocks_.push_back(FreeBlock{ptr, bytes, alignment});
    }

    SlotMemoryProvider::SlotMemoryProvider(MemoryPool& pool, SlotLayout layout)
        : pool_(&pool), layout_(std::move(layout))
    {
        // 构造期校验内存池能力，避免 reserve 时才发现 location 不支持。
        for (const BufferSpec& spec : layout_.buffers()) {
            if (!pool_->supports(spec.location)) {
                throw common::Error("SlotMemoryProvider: MemoryPool does not support buffer '" +
                                    spec.name + "' location");
            }
        }
    }

    MemoryReservation SlotMemoryProvider::reserve() const
    {
        if (layout_.buffer_count() == 0) {
            return {};
        }
        return pool_->reserve(layout_.required_bytes(), layout_.max_alignment());
    }

} // namespace fluxel::memory
