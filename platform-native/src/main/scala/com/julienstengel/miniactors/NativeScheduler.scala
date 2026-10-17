package com.julienstengel.miniactors

/** Native timer adapter using collector-aware waits and shared algorithms. */
private[miniactors] class NativeScheduler(startImmediately: Boolean = true,
    startThread: Thread => Unit = thread => thread.start()) extends ThreadedScheduler(NativeWaits, startImmediately, startThread)
