#include "execution/execution.hpp"

#include "common/common.hpp"

#include <span>
#include <string>
#include <utility>

namespace fluxel::execution {

    namespace {

        // 同池同物理槽位；不依赖地址，空布局有效。 Same pool/slot; address-independent, empty safe.
        bool same_physical_slot(const Slot& lhs, const Slot& rhs)
        {
            if (!lhs.valid() || !rhs.valid()) {
                return false;
            }
            return &lhs.layout() == &rhs.layout() && lhs.layout_id() == rhs.layout_id() &&
                   lhs.id() == rhs.id();
        }

        // 端口稠密有序、槽位有效。 Ports dense/ordered and slots valid.
        void validate_port_bindings(std::span<const JobPortBinding> bindings, const char* kind)
        {
            for (std::size_t i = 0; i < bindings.size(); ++i) {
                if (bindings[i].port_index != static_cast<PortIndex>(i)) {
                    throw common::Error(std::string("Job: ") + kind +
                                        " port bindings must be dense and ordered from 0");
                }
                if (!bindings[i].slot.valid()) {
                    throw common::Error(std::string("Job: ") + kind + " port " + std::to_string(i) +
                                        " has an invalid slot");
                }
            }
        }

        // 校验端口与槽位规则（v1 禁 in-place）。 Validate port and slot rules (v1 no in-place).
        void validate_bindings(std::span<const JobPortBinding> inputs,
                               std::span<const JobPortBinding> outputs)
        {
            validate_port_bindings(inputs, "input");
            validate_port_bindings(outputs, "output");

            // 输出单写者，不重复、不与输入重叠。 Output single-writer; no dup/input overlap.
            for (std::size_t i = 0; i < outputs.size(); ++i) {
                for (std::size_t j = 0; j < i; ++j) {
                    if (same_physical_slot(outputs[i].slot, outputs[j].slot)) {
                        throw common::Error("Job: duplicate output slot binding");
                    }
                }
                for (const JobPortBinding& input_binding : inputs) {
                    if (same_physical_slot(outputs[i].slot, input_binding.slot)) {
                        throw common::Error(
                            "Job: output slot overlaps input slot; in-place is not allowed");
                    }
                }
            }
        }

        void validate_task(const TaskDescriptor* task)
        {
            if (task == nullptr || task->fn == nullptr) {
                throw common::Error("Job: task descriptor must be valid");
            }
        }

    } // namespace

    Job::Job() noexcept = default;

    Job::Job(JobId id, const TaskDescriptor* task, std::uint64_t node_id,
             std::vector<JobPortBinding> inputs, std::vector<JobPortBinding> outputs,
             std::chrono::steady_clock::time_point created_at)
        : id_(id), task_(task), node_id_(node_id), inputs_(std::move(inputs)),
          outputs_(std::move(outputs))
    {
        if (!id_.valid()) {
            throw common::Error("Job: JobId must be valid");
        }
        validate_task(task_);
        validate_bindings(inputs_, outputs_);
        timing_.created = created_at;
    }

    Job::~Job() = default;

    void Job::reset(JobId id, const TaskDescriptor* task, std::uint64_t node_id,
                    std::span<const JobPortBinding> inputs, std::span<const JobPortBinding> outputs,
                    std::chrono::steady_clock::time_point created_at)
    {
        if (!id.valid()) {
            throw common::Error("Job: JobId must be valid");
        }
        validate_task(task);
        validate_bindings(inputs, outputs);

        // 先清空旧绑定再原地复制，保留容量。 Clear old bindings, copy new in place, keep capacity.
        inputs_.clear();
        outputs_.clear();
        inputs_.reserve(inputs.size());
        outputs_.reserve(outputs.size());
        for (const JobPortBinding& binding : inputs) {
            inputs_.push_back(JobPortBinding{binding.port_index, binding.slot});
        }
        for (const JobPortBinding& binding : outputs) {
            outputs_.push_back(JobPortBinding{binding.port_index, binding.slot});
        }
        id_ = id;
        task_ = task;
        node_id_ = node_id;
        completion_.reset();
        state_ = JobState::Ready;
        timing_ = JobTiming{};
        timing_.created = created_at;
        error_.clear();
    }

    void Job::clear() noexcept
    {
        // 释放槽位引用，保留 vector/string 容量。 Release slot refs; keep vector/string capacity.
        inputs_.clear();
        outputs_.clear();
        id_ = JobId{};
        task_ = nullptr;
        node_id_ = 0;
        completion_.reset();
        state_ = JobState::Ready;
        timing_ = JobTiming{};
        error_.clear();
    }

    JobId Job::id() const noexcept { return id_; }

    const TaskDescriptor* Job::task() const noexcept { return task_; }

    std::uint64_t Job::node_id() const noexcept { return node_id_; }

    JobState Job::state() const noexcept { return state_; }

    std::span<const JobPortBinding> Job::inputs() const noexcept
    {
        return std::span<const JobPortBinding>(inputs_.data(), inputs_.size());
    }

    std::span<JobPortBinding> Job::inputs() noexcept
    {
        return std::span<JobPortBinding>(inputs_.data(), inputs_.size());
    }

    std::span<const JobPortBinding> Job::outputs() const noexcept
    {
        return std::span<const JobPortBinding>(outputs_.data(), outputs_.size());
    }

    std::span<JobPortBinding> Job::outputs() noexcept
    {
        return std::span<JobPortBinding>(outputs_.data(), outputs_.size());
    }

    const JobPortBinding* Job::input(PortIndex port) const noexcept
    {
        return static_cast<std::size_t>(port) < inputs_.size() ? &inputs_[port] : nullptr;
    }

    JobPortBinding* Job::output(PortIndex port) noexcept
    {
        return static_cast<std::size_t>(port) < outputs_.size() ? &outputs_[port] : nullptr;
    }

    const JobPortBinding* Job::output(PortIndex port) const noexcept
    {
        return static_cast<std::size_t>(port) < outputs_.size() ? &outputs_[port] : nullptr;
    }

    const JobTiming& Job::timing() const noexcept { return timing_; }

    const std::string& Job::error() const noexcept { return error_; }

    Completion& Job::completion() noexcept { return completion_; }

    const Completion& Job::completion() const noexcept { return completion_; }

    void Job::mark_running(std::chrono::steady_clock::time_point dispatched_at)
    {
        if (state_ != JobState::Ready) {
            throw common::Error("Job::mark_running: job is not in Ready state");
        }
        state_ = JobState::Running;
        timing_.dispatched = dispatched_at;
    }

    void Job::mark_completed(std::chrono::steady_clock::time_point started_at,
                             std::chrono::steady_clock::time_point finished_at)
    {
        if (state_ != JobState::Running) {
            throw common::Error("Job::mark_completed: job is not in Running state");
        }
        state_ = JobState::Completed;
        timing_.started = started_at;
        timing_.finished = finished_at;
    }

    void Job::mark_failed(std::string error, std::chrono::steady_clock::time_point started_at,
                          std::chrono::steady_clock::time_point finished_at)
    {
        if (state_ != JobState::Running) {
            throw common::Error("Job::mark_failed: job is not in Running state");
        }
        state_ = JobState::Failed;
        error_ = std::move(error);
        timing_.started = started_at;
        timing_.finished = finished_at;
    }

    void Job::mark_canceled(std::string reason, std::chrono::steady_clock::time_point canceled_at)
    {
        if (state_ != JobState::Ready) {
            throw common::Error("Job::mark_canceled: job is not in Ready state");
        }
        state_ = JobState::Canceled;
        error_ = std::move(reason);
        timing_.finished = canceled_at;
    }

} // namespace fluxel::execution
