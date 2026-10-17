// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Native pool adapter retaining collector-aware blocking waits. */
private[miniactors] class NativeWorkerPool(config: NativePoolConfig,
    startImmediately: Boolean = true, startThread: Thread => Unit = thread => thread.start())
    extends ThreadedWorkerPool(config.throughput, config.threadCount, NativeWaits, startImmediately, startThread)
