// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Unpublished actual owner phase assessment; no application state, result or cause is retained. */
private[miniactors] final case class CaptureObservation(ticket: CaptureTicket, source: CaptureObservationSource,
    outcome: CaptureSettlement)
