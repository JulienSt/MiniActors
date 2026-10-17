// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Identity of one SDK worker generation's cleanup ownership, containing no worker or resource reference.
  *
  * A cell creates one fresh token per generation and keeps it private. Installed keys retain this small token to reject
  * reassignment, so an observation handle cannot accidentally retain the cell, its mailbox or another registration's cleanup
  * callback. The token is an internal identity capability and is never returned through the public finalization API.
  */
final private[miniactors] class FinalizerOwner
