// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

class NativeCommittedRetentionSpec extends CommittedRetentionContract {
  protected def newRetentionSystem(): WorkerSystem = new NativeWorkerSystem(NativePoolConfig(1, 64))
}
