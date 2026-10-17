package miniactors

class NativeOneShotOrderingSpec extends ThreadedOneShotOrderingContract {
  protected def timerWaits: ThreadedWaits = NativeWaits
}
