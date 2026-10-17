// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Outcome published after the worker handler and stop cleanup have finished. */
enum WorkerCompletion {
  case TerminalProcessed
  case Unsupported
  case StoppedBeforeTerminal
  case Failed(reason: String, cause: Option[Throwable] = None)
}
