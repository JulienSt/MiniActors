package com.julienstengel.miniactors

class NativeCollectorCompletionSpec extends CollectorCompletionContract {
  protected def createWorkerSystem(): WorkerSystem =
    new NativeWorkerSystem(NativePoolConfig(threadCount = 2, throughput = 1))
}
