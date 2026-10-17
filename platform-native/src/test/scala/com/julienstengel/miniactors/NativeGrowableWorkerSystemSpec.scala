package com.julienstengel.miniactors

class NativeGrowableWorkerSystemSpec extends GrowableWorkerSystemContract {
  protected def newGrowableSystem(): WorkerSystem = new NativeWorkerSystem(NativePoolConfig(2, 64))
}
