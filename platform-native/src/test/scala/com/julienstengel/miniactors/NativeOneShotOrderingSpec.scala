package com.julienstengel.miniactors

class NativeOneShotOrderingSpec extends ThreadedOneShotOrderingContract {
  protected def timerWaits: ThreadedWaits = NativeWaits
}
