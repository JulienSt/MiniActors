// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Opt-in stderr tracing for the threaded runtime, enabled via the
  * `MINIACTORS_NATIVE_DEBUG` environment variable. Exists because the Native
  * scheduler and pool threads are otherwise invisible when a spawn or timer
  * wedges — the tags reconstruct the thread interleaving after the fact.
  */
private[miniactors] object ThreadedWorkerDebug {

  private val Enabled: Boolean =
    Option(System.getenv("MINIACTORS_NATIVE_DEBUG")).exists(v => v == "1" || v.equalsIgnoreCase("true"))

  /** Write one trace line when tracing is enabled. Returns 1 if the line
    * was written, so callers can count emitted diagnostics if they care.
    */
  def log(tag: String, detail: String): Int = {
    if (Enabled) {
      val threadName = Thread.currentThread().getName()
      System.err.print(s"[miniactors-native] $tag thread=$threadName detail=$detail" + System.lineSeparator())
      1
    } else {
      0
    }
  }
}
