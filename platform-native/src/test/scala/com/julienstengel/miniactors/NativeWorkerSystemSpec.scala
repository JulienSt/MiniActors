// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

class NativeWorkerSystemSpec extends ThreadedWorkerSystemContract[NativePoolConfig, NativeWorkerPool] {
  protected def poolConfig(threadCount: Int, throughput: Int): NativePoolConfig = NativePoolConfig(threadCount, throughput)
  protected def newSystem(config: NativePoolConfig): NativeWorkerSystem = new NativeWorkerSystem(config)
  protected def threadCount(config: NativePoolConfig): Int = config.threadCount
  protected def throughput(config: NativePoolConfig): Int = config.throughput
}
