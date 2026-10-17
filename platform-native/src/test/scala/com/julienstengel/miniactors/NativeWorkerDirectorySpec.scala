// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

class NativeWorkerDirectorySpec extends WorkerDirectoryContract {
  protected def createWorkerSystem(): WorkerSystem =
    new NativeWorkerSystem(NativePoolConfig(threadCount = 2, throughput = 1))
}
