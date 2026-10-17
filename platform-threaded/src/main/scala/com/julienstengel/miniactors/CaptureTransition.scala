// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Unpublished interpreter result. Observations never become part of retained application state. */
private[miniactors] final case class CaptureTransition[A](state: WorkerCellState[A], observations: List[CaptureObservation])
