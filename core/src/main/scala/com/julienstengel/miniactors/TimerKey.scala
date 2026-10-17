// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Identity of a keyed timer registration.
  *
  * A marker trait instead of `Any` so timer keys stay type-checked: domain code
  * declares `case object GravityKey extends TimerKey` and gets identity-based
  * equality, while dynamic call sites build ad-hoc keys via `TimerKey("name")`
  * and get value-based equality. Two timers registered under equal keys share
  * one slot — starting the second cancels the first.
  *
  * Implementations choose identity equality for singleton key objects or
  * value equality for keys created from names, so callers can cancel a timer
  * only when they retain an equal key.
  */
trait TimerKey

object TimerKey {

  /** Build a value-equal key from a plain name. Two `TimerKey("tick")` calls
    * yield equal keys, so dynamically-named timers can be cancelled from a
    * different call site than the one that started them.
    *
    * @param name stable text used to compare keys created by this factory
    * @return key that compares equal to keys created from the same name
    */
  def apply(name: String): TimerKey = Named(name)

  private final case class Named(name: String) extends TimerKey
}
