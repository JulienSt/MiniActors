// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

class NativeScopedSignalSpec extends ScopedSignalContract {
  protected def createScopedSystem(): WorkerSystem =
    new NativeWorkerSystem(NativePoolConfig(threadCount = 2, throughput = 1))
}
