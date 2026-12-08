import Breeze
import Foundation
import Testing

@MainActor
struct RefetchTriggerNetworkPathTests {
    private let path = AsyncStream<Bool>.makeStream()
    private let sleeper = TestSleeper()

    @Test
    func firesOnceAPathThatCameBackHasStayedSatisfiedForTheDelay() async {
        sleeper.isHeld = true
        let events = StateRecorder(trigger().events())
        path.continuation.yield(false)
        path.continuation.yield(true)

        #expect(await eventually { sleeper.delays == [1] })
        #expect(await eventually(timeout: 0.2) { !events.states.isEmpty } == false)
        sleeper.release()

        #expect(await eventually { events.states.count == 1 })
        events.stop()
    }

    @Test
    func aSwitchBetweenNetworksThatStaysConnectedFires() async {
        let events = StateRecorder(trigger().events())
        path.continuation.yield(true)
        path.continuation.yield(true)

        #expect(await eventually { events.states.count == 1 })
        #expect(sleeper.delays == [1])
        events.stop()
    }

    @Test
    func ignoresThePathItStartsOnAndAPathThatIsLost() async {
        let events = StateRecorder(trigger().events())
        path.continuation.yield(true)
        path.continuation.yield(false)

        #expect(await eventually(timeout: 0.2) { !events.states.isEmpty || !sleeper.delays.isEmpty } == false)
        events.stop()
    }

    @Test
    func aPathLostBeforeTheDelayEndsDoesNotFireUntilItComesBackAndSettles() async {
        sleeper.isHeld = true
        let events = StateRecorder(trigger().events())
        path.continuation.yield(false)
        path.continuation.yield(true)
        #expect(await eventually { sleeper.delays == [1] })

        path.continuation.yield(false)
        #expect(await eventually(timeout: 0.2) { !events.states.isEmpty } == false)
        path.continuation.yield(true)
        #expect(await eventually { sleeper.delays == [1, 1] })
        sleeper.release()

        #expect(await eventually { events.states.count == 1 })
        #expect(await eventually(timeout: 0.2) { events.states.count > 1 } == false)
        events.stop()
    }

    private func trigger() -> RefetchTrigger {
        let updates = path.stream
        return .networkPath(updates: { updates }, sleep: sleeper.sleep)
    }
}
