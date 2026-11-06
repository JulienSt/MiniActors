// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

class NativeRequestSettlementSpec extends RequestSettlementContract {
  protected def createSystem(): WorkerSystem = new NativeWorkerSystem(NativePoolConfig.blocking(1))
  protected def settlementWaits: ThreadedWaits = NativeWaits
}
