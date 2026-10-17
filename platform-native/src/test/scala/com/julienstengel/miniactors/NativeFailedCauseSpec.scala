package com.julienstengel.miniactors

class NativeFailedCauseSpec extends FailedCauseContract {
  protected def createSystem(): WorkerSystem =
    new NativeWorkerSystem(NativePoolConfig.blocking(1))
}
