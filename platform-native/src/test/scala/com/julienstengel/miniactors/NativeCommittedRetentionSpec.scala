package com.julienstengel.miniactors

class NativeCommittedRetentionSpec extends CommittedRetentionContract {
  protected def newRetentionSystem(): WorkerSystem = new NativeWorkerSystem(NativePoolConfig(1, 64))
}
