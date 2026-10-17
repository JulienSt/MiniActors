package com.julienstengel.miniactors

class NativeWorkerDirectorySpec extends WorkerDirectoryContract {
  protected def createWorkerSystem(): WorkerSystem =
    new NativeWorkerSystem(NativePoolConfig(threadCount = 2, throughput = 1))
}
