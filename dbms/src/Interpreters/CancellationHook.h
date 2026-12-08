// Copyright 2024 PingCAP, Inc.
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

#pragma once

#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <type_traits>
#include <utility>
#include <vector>

namespace DB
{
using CancellationHook = std::function<bool()>;

/// A callable that is declared noexcept. Cancellation callbacks are registered
/// from many places and run on threads that must not unwind, so a callable that
/// may throw is rejected at compile time instead of being handled at run time.
template <typename F>
concept NoexceptInvocable = std::is_nothrow_invocable_v<const std::decay_t<F> &>;

/// Type-erased callback that can only be built from a NoexceptInvocable. The
/// constraint is checked at compile time, so a callback that may throw cannot be
/// registered. A callable that violates its own noexcept specification
/// terminates instead of unwinding through a cancellation path, which must never
/// fail halfway.
class NoexceptCallback
{
public:
    template <typename F>
        requires(NoexceptInvocable<F> && !std::is_same_v<std::decay_t<F>, NoexceptCallback>)
    explicit NoexceptCallback(F && callback)
        : impl(std::make_unique<Model<std::decay_t<F>>>(std::forward<F>(callback)))
    {}

    NoexceptCallback(NoexceptCallback &&) noexcept = default;
    NoexceptCallback & operator=(NoexceptCallback &&) noexcept = default;
    NoexceptCallback(const NoexceptCallback &) = delete;
    NoexceptCallback & operator=(const NoexceptCallback &) = delete;

    void operator()() const noexcept { impl->call(); }

private:
    struct Concept
    {
        virtual ~Concept() = default;
        virtual void call() const noexcept = 0;
    };

    template <typename F>
    struct Model final : Concept
    {
        explicit Model(F callback_) : callback(std::move(callback_)) {}
        void call() const noexcept override { callback(); }
        F callback;
    };

    std::unique_ptr<const Concept> impl;
};

// Shared by a request's Context copies, including while its executor is being
// constructed. Callbacks must be non-blocking, must not retain the request
// itself, and must be noexcept: a throwing callable is rejected at compile time.
class CancellationSource
{
public:
    bool isCancelled() const { return cancelled.load(std::memory_order_acquire); }

    template <NoexceptInvocable F>
    void addCallback(F && callback)
    {
        NoexceptCallback erased(std::forward<F>(callback));
        {
            std::lock_guard lock(mutex);
            if (!isCancelled())
            {
                callbacks.push_back(std::move(erased));
                return;
            }
        }
        erased();
    }

    void cancel()
    {
        std::vector<NoexceptCallback> pending;
        {
            std::lock_guard lock(mutex);
            if (cancelled.exchange(true, std::memory_order_acq_rel))
                return;
            pending.swap(callbacks);
        }
        // Never run callbacks under the registry lock. Callbacks are noexcept by
        // construction, so one of them cannot prevent the others from running.
        for (auto & callback : pending)
            callback();
    }

private:
    std::atomic<bool> cancelled{false};
    std::mutex mutex;
    std::vector<NoexceptCallback> callbacks;
};
} // namespace DB
