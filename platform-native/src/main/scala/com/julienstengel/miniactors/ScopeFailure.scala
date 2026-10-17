// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import scala.util.control.Exception.catchingPromiscuously

/** Native scope rejection or original acquisition failure; no case implies resource release. */
enum ScopeFailure {
  case UnknownScope, Exhausted, InvalidPlan, ScopeSealed, Preparing
  case UnplannedWorker, WorkerAlreadyClaimed, ConfigurationMismatch
  case AcquisitionFailed(cause: Throwable)
  case AcquisitionUncertain(cause: Throwable)
  case StartupFailed(cause: Throwable)
  case PreparationFailed(cause: Throwable)
  case BehaviorFailed(cause: Throwable)
  case SpawnFailed(cause: Throwable)
  case BindRejected(failure: AddressFailure)
  case ClosingFailed(cause: Throwable)

  /** Render the original variant without allowing hostile cause text to break cleanup.
    * Ordinary causes retain the generated enum format; failed text uses the actual cause class.
    * The cause remains the identical field value for later typed inspection.
    * @return safe diagnostic text, independently of physical scope ownership or termination
    */
  override final def toString: String = this match {
    case AcquisitionFailed(cause) => describeCause(cause)
    case AcquisitionUncertain(cause) => describeCause(cause)
    case StartupFailed(cause) => describeCause(cause)
    case PreparationFailed(cause) => describeCause(cause)
    case BehaviorFailed(cause) => describeCause(cause)
    case SpawnFailed(cause) => describeCause(cause)
    case ClosingFailed(cause) => describeCause(cause)
    case BindRejected(failure) => s"BindRejected($failure)"
    case _ => productPrefix
  }

  private def describeCause(cause: Throwable): String = {
    val text = catchingPromiscuously[String](classOf[Throwable]).opt(cause.toString)
      .getOrElse(cause.getClass.getName)
    s"$productPrefix($text)"
  }
}
