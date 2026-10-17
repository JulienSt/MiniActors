package com.julienstengel.miniactors

class NativeScopedSignalSpec extends ScopedSignalContract {
  protected def createScopedSystem(): WorkerSystem =
    new NativeWorkerSystem(NativePoolConfig(threadCount = 2, throughput = 1))
}
