// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <Common/config.h> // for ENABLE_NEXT_GEN_COLUMNAR
#if ENABLE_NEXT_GEN_COLUMNAR
#include <Storages/ColumnarCancellation.h>
#include <fmt/format.h>

#include <atomic>
#include <mutex>
#include <string>

namespace DB
{
namespace
{
// The extension version this TiFlash build was compiled against. It must be
// bumped together with the version published by the Rust side
// (contrib/tiflash-columnar-hub/hub-runtime/src/columnar_impls.rs).
constexpr uint32_t EXTENSION_VERSION = 1;

// Process-wide cache of the extension table validated at start-up.
struct ColumnarCancellationExtensionState
{
    std::atomic<const ColumnarCancellationInterfaces *> interfaces{nullptr};
    std::string error;
    std::once_flag once;
};

ColumnarCancellationExtensionState & extensionState()
{
    static ColumnarCancellationExtensionState state;
    return state;
}
} // namespace

void ColumnarCancellation::validateExtension()
{
    auto & state = extensionState();
    // std::call_once keeps the check to exactly one proxy probe per process and
    // is safe when several start-up paths call it.
    std::call_once(state.once, [&state] {
        const auto * i = tiflash_columnar_get_cancellation_interfaces();
        if (i == nullptr)
        {
            state.error = "tiflash_columnar_get_cancellation_interfaces() returned null";
            return;
        }
        // The version must match EXACTLY, and that is intentional: it identifies
        // the whole extension contract, not only the struct layout. A newer proxy
        // may keep the same struct size while changing the meaning of an existing
        // entry point (for example, which thread is allowed to enter a scope), and
        // the columnar proxy is built and deployed together with TiFlash. So a
        // mismatch is a deployment error that must fail start-up rather than be
        // tolerated or adapted to at runtime. When the contract changes, bump
        // EXTENSION_VERSION here and the `version` field in columnar_impls.rs.
        if (i->version != EXTENSION_VERSION)
        {
            state.error = fmt::format(
                "columnar cancellation extension version mismatch: "
                "TiFlash expects version {}, proxy provides version {}",
                EXTENSION_VERSION,
                i->version);
            return;
        }
        // A larger table is accepted so that later versions can append entry
        // points without breaking older TiFlash builds; a smaller one cannot be
        // used safely because the required fields would be missing.
        if (i->size < sizeof(ColumnarCancellationInterfaces))
        {
            state.error = fmt::format(
                "columnar cancellation extension is truncated: TiFlash needs {} bytes, proxy provides {}",
                sizeof(ColumnarCancellationInterfaces),
                i->size);
            return;
        }
        state.interfaces.store(i, std::memory_order_release);
    });
    // A failure is cached too: if a caller swallows this exception, later uses
    // report the same deployment error without probing the proxy again.
    RUNTIME_CHECK_MSG(state.interfaces.load(std::memory_order_acquire) != nullptr, "{}", state.error);
}

const ColumnarCancellationInterfaces * ColumnarCancellation::getInterfaces()
{
    // The table is validated once during start-up (see validateExtension). Reaching
    // a token without that validation means an entry point skipped start-up wiring.
    const auto * i = extensionState().interfaces.load(std::memory_order_acquire);
    RUNTIME_CHECK_MSG(i != nullptr, "columnar cancellation extension was not validated during start-up");
    return i;
}
} // namespace DB
#endif
