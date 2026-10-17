// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

class NativeGrowableWorkerSystemSpec extends GrowableWorkerSystemContract {
  protected def newGrowableSystem(): WorkerSystem = new NativeWorkerSystem(NativePoolConfig(2, 64))
}
