// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Synchronous ownership update requested on the current worker's own context.
  *
  * Install publishes the offered cleanup before subsequent failable work. Adopt replaces the latest view of that same logical
  * allocation and advances its revision without disposing the obsolete view or accumulating callbacks. The JS runtime supports
  * these updates for the current worker and actual stop. Retire specifies synchronous consumption of the current revision,
  * followed by its actual cleanup Try; repeating that exact retired capability reads its cached result, including after stop. A
  * reentrant Retire while that exact callback runs reports InProgress without invoking cleanup again. Other platform contexts
  * retain Unsupported rather than claiming ownership or completion.
  *
  * RetireWith specifies one atomic latest-view update and consumption of the SAME logical allocation: the obsolete callback must
  * never run, including on a reentrant stop during the new callback. JS creates and consumes the new revision before invoking
  * user cleanup; it returns that retired capability with its actual Try. Repeating Retire on that exact new capability reads the
  * cached result. Stale, foreign or stopped RetireWith requests are rejected without invoking the offered callback.
  *
  * @tparam R
  *   actual result type of cleanup for this obligation
  */
enum FinalizerTransition[R] {
    case Install()
    case Adopt(latestCleanup: () => R)
    case Retire()
    case RetireWith(latestCleanup: () => R)
}
