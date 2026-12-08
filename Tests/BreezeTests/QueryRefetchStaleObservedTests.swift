import Breeze
import Foundation
import Testing

@MainActor
struct QueryRefetchStaleObservedTests {
    private let clock = TestClock()
    private let source = TestSource(value: "first")
    private let otherSource = TestSource(value: "other")
    private let trigger = AsyncStream<Void>.makeStream()
    private let directory = FileManager.default.temporaryDirectory
        .appendingPathComponent("query-refetch-stale-observed-\(UUID().uuidString)", isDirectory: true)

    @Test
    func refetchesAnObservedQueryOnlyOnceItIsStale() async {
        let store = makeStore()
        let recorder = await observeLoaded(store, query())
        source.value = "second"
        clock.advance(by: 59)

        fire()
        #expect(await eventually(timeout: 0.2) { source.fetchCount > 1 } == false)
        #expect(recorder.states.last?.data == "first")
        clock.advance(by: 1)
        fire()

        #expect(await eventually { recorder.states.last?.data == "second" && recorder.states.last?.isStale == false })
        #expect(source.fetchCount == 2)
        recorder.stop()
    }

    @Test
    func leavesAStaleQueryNobodyObservesAlone() async throws {
        let store = makeStore()
        let observed = await observeLoaded(store, query(key: QueryKey("api/other"), source: otherSource))
        try await store.refetch(query())
        clock.advance(by: 60)

        fire()

        #expect(await eventually { otherSource.fetchCount == 2 })
        #expect(await eventually(timeout: 0.2) { source.fetchCount > 1 } == false)
        observed.stop()
    }

    @Test
    func joinsAFetchThatIsAlreadyRunning() async throws {
        let store = makeStore()
        let recorder = await observeLoaded(store, query())
        clock.advance(by: 60)
        source.value = "second"
        source.isHeld = true
        let running = Task { try await store.refetch(query()) }
        #expect(await eventually { source.fetchCount == 2 })

        fire()
        #expect(await eventually(timeout: 0.2) { source.fetchCount > 2 } == false)
        source.release()

        #expect(try await running.value == "second")
        #expect(await eventually { recorder.states.last?.data == "second" })
        #expect(source.fetchCount == 2)
        recorder.stop()
    }

    @Test
    func refetchesAFailedFirstLoadAndAFailedRefetchAfterAnInvalidation() async {
        let store = makeStore()
        source.error = TestError()
        let failedLoad = StateRecorder(store.observe(query()))
        #expect(await eventually { failedLoad.states.last?.error != nil && failedLoad.states.last?.isFetching == false })
        let invalidated = await observeLoaded(store, query(key: QueryKey("api/other"), source: otherSource))
        otherSource.error = TestError()
        await store.invalidate(QueryFilter("api/other"))
        #expect(await eventually { invalidated.states.last?.error != nil && invalidated.states.last?.isFetching == false })
        source.error = nil
        otherSource.error = nil
        otherSource.value = "changed"

        fire()

        #expect(await eventually { failedLoad.states.last?.data == "first" && invalidated.states.last?.data == "changed" })
        #expect(source.fetchCount == 2)
        #expect(otherSource.fetchCount == 3)
        failedLoad.stop()
        invalidated.stop()
    }

    @Test
    func leavesAFreshEntryWhoseExplicitRefetchFailedUntilItGoesStale() async {
        let store = makeStore()
        let recorder = await observeLoaded(store, query())
        source.error = TestError()
        await #expect(throws: TestError.self) { try await store.refetch(query()) }
        source.error = nil
        source.value = "second"
        clock.advance(by: 59)

        fire()
        #expect(await eventually(timeout: 0.2) { source.fetchCount > 2 } == false)
        #expect(recorder.states.last?.data == "first")
        clock.advance(by: 1)
        fire()

        #expect(await eventually { recorder.states.last?.data == "second" })
        #expect(source.fetchCount == 3)
        recorder.stop()
    }

    @Test
    func aQueryWhoseObserversOptOutOfTriggersStillRefetchesOnSubscribeAndInvalidation() async {
        let store = makeStore()
        let optedOut = await observeLoaded(store, query(), refetchesOnTriggers: false)
        source.value = "second"
        clock.advance(by: 60)

        fire()
        #expect(await eventually(timeout: 0.2) { source.fetchCount > 1 } == false)
        let subscribed = StateRecorder(store.observe(query(), refetchesOnTriggers: false))
        #expect(await eventually { optedOut.states.last?.data == "second" && subscribed.states.last?.data == "second" })
        #expect(source.fetchCount == 2)
        source.value = "third"
        await store.invalidate(QueryFilter("api/items"))

        #expect(await eventually { optedOut.states.last?.data == "third" })
        #expect(source.fetchCount == 3)
        optedOut.stop()
        subscribed.stop()
    }

    @Test
    func refetchesOnceWhenAnyObserverOfTheQueryRefetchesOnTriggers() async {
        let store = makeStore()
        let optedOut = await observeLoaded(store, query(), refetchesOnTriggers: false)
        let optedIn = await observeLoaded(store, query())
        source.value = "second"
        clock.advance(by: 60)

        fire()

        #expect(await eventually { optedOut.states.last?.data == "second" && optedIn.states.last?.data == "second" })
        #expect(source.fetchCount == 2)
        optedOut.stop()
        optedIn.stop()
    }

    @Test
    func aReconnectSkipsAQueryWhoseObserversOptOutOfTriggers() async {
        let path = AsyncStream<Bool>.makeStream()
        let updates = path.stream
        let store = QueryStore(
            directory: directory,
            now: { [clock] in clock.now },
            isRetryable: { _ in false },
            refetchTriggers: [.networkPath(updates: { updates }, sleep: { _ in })]
        )
        let optedOut = await observeLoaded(store, query(), refetchesOnTriggers: false)
        let optedIn = await observeLoaded(store, query(key: QueryKey("api/other"), source: otherSource))
        source.value = "second"
        otherSource.value = "changed"
        clock.advance(by: 60)

        path.continuation.yield(true)
        path.continuation.yield(false)
        path.continuation.yield(true)

        #expect(await eventually { optedIn.states.last?.data == "changed" })
        #expect(await eventually(timeout: 0.2) { source.fetchCount > 1 } == false)
        #expect(optedOut.states.last?.data == "first")
        optedOut.stop()
        optedIn.stop()
    }

    private func makeStore() -> QueryStore {
        let events = trigger.stream
        return QueryStore(directory: directory, now: { [clock] in clock.now }, isRetryable: { _ in false }, refetchTriggers: [RefetchTrigger { events }])
    }

    private func fire() {
        trigger.continuation.yield()
    }

    private func query(key: QueryKey = QueryKey("api/items"), source: TestSource? = nil) -> Query<String> {
        Query(key: key, policy: QueryPolicy(staleAfter: 60, expiresAfter: 600), fetch: (source ?? self.source).fetch)
    }

    private func observeLoaded(
        _ store: QueryStore,
        _ query: Query<String>,
        refetchesOnTriggers: Bool = true
    ) async -> StateRecorder<QueryState<String>> {
        let recorder = StateRecorder(store.observe(query, refetchesOnTriggers: refetchesOnTriggers))
        #expect(await eventually { recorder.states.last?.data != nil && recorder.states.last?.isFetching == false })
        return recorder
    }
}
