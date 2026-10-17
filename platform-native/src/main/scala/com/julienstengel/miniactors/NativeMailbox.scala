// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Native bounded mailbox with atomic FIFO admission and overflow policies. */
private[miniactors] class NativeMailbox[A](capacity: Int, overflowPolicy: OverflowPolicy)
    extends ThreadedMailbox[A](capacity, overflowPolicy)
