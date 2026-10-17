// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import scala.util.Try

/** Distinguishes accepted ownership updates from an actual cleanup result.
  *
  * Installed and Adopted carry the only current revision accepted for an update; neither implies cleanup. Completed carries the
  * exact retired capability and the Try produced by its real callback, including the original cleanup exception. InProgress means
  * retirement has been claimed but has not returned a result; Rejected invokes nothing and leaves ownership unchanged. Completed
  * and InProgress are issued only for the exact consumed revision, so a foreign owner or obsolete view cannot receive a
  * fabricated result. A cleanup result is never a worker-termination receipt; other platform contexts remain Unsupported.
  *
  * @tparam R
  *   actual cleanup result type retained by the registration
  */
enum FinalizationOutcome[R] {
    case Installed(current: FinalizerRegistration[R])
    case Adopted(current: FinalizerRegistration[R])
    case Completed(retired: FinalizerRegistration[R], result: Try[R])
    case InProgress()
    case Rejected(reason: FinalizerRejection)
}
