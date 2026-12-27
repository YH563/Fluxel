#pragma once

namespace fluxel::runtime {

    // 公开运行时接口将在高层 Runtime/Pipeline 设计中补充。
    // The public runtime interface will be added in the high-level Runtime/Pipeline design.
    // Slot/SlotPool/Job/JobPool 等当前原语属于内部传递语义，
    // 位于 buffer/execution 模块，仅限 runtime 内部与内部测试使用。
    // Current primitives such as Slot/SlotPool/Job/JobPool are internal passing semantics,
    // located in the buffer/execution modules, and are limited to runtime internals and
    // internal tests.

} // namespace fluxel::runtime
