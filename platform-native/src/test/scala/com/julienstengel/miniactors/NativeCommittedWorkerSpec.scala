// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

class NativeCommittedWorkerSpec extends CommittedWorkerContract {
  protected def committedWaits: ThreadedWaits = NativeWaits
  protected def newCommittedSystem(): WorkerSystem = new NativeWorkerSystem(NativePoolConfig(2, 64))
}
