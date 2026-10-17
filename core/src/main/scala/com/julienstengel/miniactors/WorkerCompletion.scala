package com.julienstengel.miniactors

/** Outcome published after the worker handler and stop cleanup have finished. */
enum WorkerCompletion {
  case TerminalProcessed
  case Unsupported
  case StoppedBeforeTerminal
  case Failed(reason: String, cause: Option[Throwable] = None)
}
