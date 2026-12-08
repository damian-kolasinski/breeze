import Breeze
import Foundation
import Testing

@MainActor
struct QuerySetDataTests {
    private let clock = TestClock()
    private let source = TestSource(value: "fetched")
    private let directory = FileManager.default.temporaryDirectory
        .appendingPathComponent("query-set-data-\(UUID().uuidString)", isDirectory: true)

    @Test
    func servesSetDataWithoutFetchingUntilItGoesStale() async {
        let store = makeStore()
        store.setData("set", for: query())

        let fresh = StateRecorder(store.observe(query()))
        #expect(await eventually { fresh.states.map(\.data) == ["set"] })
        fresh.stop()
        clock.advance(by: 60)
        let stale = StateRecorder(store.observe(query()))

        #expect(await eventually { stale.states.last?.data == "fetched" })
        #expect(stale.states.first?.data == "set")
        #expect(source.fetchCount == 1)
        stale.stop()
    }

    @Test
    func deliversSetDataInPlaceOfAFailedFetchToCurrentObservers() async {
        let store = makeStore()
        source.error = TestError()
        let recorder = StateRecorder(store.observe(query()))
        #expect(await eventually { recorder.states.last?.error is TestError })

        store.setData("set", for: query())

        #expect(await eventually { recorder.states.last?.data == "set" })
        #expect(recorder.states.last?.error == nil)
        #expect(recorder.states.last?.isStale == false)
        #expect(source.fetchCount == 1)
        recorder.stop()
    }

    @Test
    func releasesAnUnobservedSetEntryOnceItExpires() async {
        let store = makeStore()
        weak var released: SetPayload?
        do {
            let payload = SetPayload()
            released = payload
            store.setData(payload, for: Query(key: QueryKey("api/payload"), policy: QueryPolicy(staleAfter: 0.05, expiresAfter: 0.1)) { SetPayload() })
        }
        #expect(released != nil)

        clock.advance(by: 1)

        #expect(await eventually { released == nil })
    }

    @Test
    func dropsSetDataFromAFetchItsClosedStoreCancelled() async {
        let store = makeStore()
        let nextUserStore = QueryStore(directory: directory.appendingPathComponent("next", isDirectory: true), now: { [clock] in clock.now }, isRetryable: { _ in false }, refetchTriggers: [])
        let gate = Gate()
        let seeding = Seeding()
        let item = query()
        let list = Query(key: QueryKey("api/items"), policy: QueryPolicy(staleAfter: 60, expiresAfter: 600)) {
            await gate.wait()
            await nextUserStore.setData("set", for: item)
            await seeding.finish()
            return "list"
        }
        let recorder = StateRecorder(store.observe(list))
        #expect(await eventually { gate.isWaiting })

        store.close()

        await store.waitForPendingWrites()
        gate.open()
        #expect(await eventually { seeding.isFinished })
        let next = StateRecorder(nextUserStore.observe(item))

        #expect(await eventually { next.states.last?.data == "fetched" })
        #expect(next.states.first?.isLoading == true)
        recorder.stop()
        next.stop()
    }

    @Test
    func persistsSetDataForAQueryWithPersistence() async {
        let store = makeStore()
        store.setData("set", for: query(persistence: .json))
        await store.waitForPendingWrites()

        let recorder = StateRecorder(makeStore().observe(query(persistence: .json)))

        #expect(await eventually { recorder.states.map(\.data) == ["set"] })
        #expect(source.fetchCount == 0)
        recorder.stop()
    }

    @Test
    func setsEachValueOfAListUnderTheQueryItsKeyPathNames() async {
        let store = makeStore()

        store.setData(["a", "b"], by: \.self, for: item(_:))

        let first = StateRecorder(store.observe(item("a")))
        let second = StateRecorder(store.observe(item("b")))
        #expect(await eventually { first.states.map(\.data) == ["a"] && second.states.map(\.data) == ["b"] })
        #expect(source.fetchCount == 0)
        first.stop()
        second.stop()
    }

    @Test
    func letsAFetchAlreadyRunningLandAfterSetData() async {
        let store = makeStore()
        source.isHeld = true
        let recorder = StateRecorder(store.observe(query()))
        #expect(await eventually { source.fetchCount == 1 })

        store.setData("set", for: query())
        #expect(await eventually { recorder.states.last?.data == "set" })
        source.release()

        #expect(await eventually { recorder.states.last?.data == "fetched" && recorder.states.last?.isFetching == false })
        recorder.stop()
    }

    @Test
    func updatesDataRestoredFromDiskWithoutFetchingIt() async {
        let first = makeStore()
        first.setData("set", for: query(persistence: .json))
        first.close()
        await first.waitForPendingWrites()
        let store = makeStore()

        store.setData(for: query(persistence: .json)) { $0.map { $0 + "!" } }

        let recorder = StateRecorder(store.observe(query(persistence: .json)))
        #expect(await eventually { recorder.states.map(\.data) == ["set!"] })
        #expect(recorder.states.last?.isStale == false)
        #expect(source.fetchCount == 0)
        recorder.stop()
    }

    @Test
    func leavesTheEntryUntouchedWhenTheUpdateReturnsNil() async {
        let store = makeStore()
        store.setData(for: query()) { $0.map { $0 + "!" } }
        let empty = StateRecorder(store.observe(query()))
        #expect(await eventually { empty.states.last?.data == "fetched" })
        #expect(empty.states.first?.isLoading == true)
        empty.stop()
        clock.advance(by: 60)

        store.setData(for: query()) { _ in nil }

        let stale = StateRecorder(store.observe(query()))
        #expect(await eventually { stale.states.count >= 2 && stale.states.last?.isFetching == false })
        #expect(stale.states.first?.data == "fetched")
        #expect(stale.states.first?.isStale == true)
        #expect(source.fetchCount == 2)
        stale.stop()
    }

    private func makeStore() -> QueryStore {
        QueryStore(directory: directory, now: { [clock] in clock.now }, isRetryable: { _ in false }, refetchTriggers: [])
    }

    private func query(persistence: QueryPersistence<String>? = nil) -> Query<String> {
        Query(
            key: QueryKey("api/items/1"),
            policy: QueryPolicy(staleAfter: 60, expiresAfter: 600),
            persistence: persistence,
            fetch: source.fetch
        )
    }

    private func item(_ id: String) -> Query<String> {
        Query(key: QueryKey("api/items/\(id)"), policy: QueryPolicy(staleAfter: 60, expiresAfter: 600), fetch: source.fetch)
    }
}

private final class SetPayload: Equatable, Sendable {
    static func == (lhs: SetPayload, rhs: SetPayload) -> Bool {
        lhs === rhs
    }
}

@MainActor
private final class Seeding {
    private(set) var isFinished = false

    func finish() {
        isFinished = true
    }
}
