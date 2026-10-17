// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Explicit refusal of a requested ownership transition, without an implied cleanup.
  *
  * Unsupported identifies a runtime or requested ownership update which is not supported. It neither acquires the offered
  * resource nor invokes its callback; callers must preserve their existing ownership until a supporting runtime accepts it. This
  * initial capability does not yet expose a more specific rejection taxonomy.
  */
enum FinalizerRejection {
    case Unsupported
}
