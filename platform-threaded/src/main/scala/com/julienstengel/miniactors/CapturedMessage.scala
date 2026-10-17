// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Actual opt-in queue entry. Never retained by a ticket, scope, or completion receipt. */
private[miniactors] final case class CapturedMessage[A](message: A, ticket: Option[CaptureTicket])
