package com.julienstengel.miniactors

class NativeScopedStopSpec extends ScopedStopContract {
  protected def createStopSystem(): WorkerSystem =
    new NativeWorkerSystem(NativePoolConfig(threadCount = 2, throughput = 1))
}
