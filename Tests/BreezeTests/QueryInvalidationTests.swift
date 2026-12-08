import Breeze
import Foundation
import Testing

@MainActor
struct QueryInvalidationTests {
    private let clock = TestClock()
    private let source = TestSource(value: "first")
    private let otherSource = TestSource(value: "other")
    private let directory = FileManager.default.temporaryDirectory
        .appendingPathComponent("query-invalidation-\(UUID().uuidString)", isDirectory: true)

    @Test
    func refetchesEveryObservedQueryTheFilterMatches() async {
        let store = makeStore()
        let items = await observeLoaded(store, query())
        let other = await observeLoaded(store, query(key: QueryKey("api/other"), source: otherSource))
        source.value = "second"
        otherSource.value = "changed"

        await store.invalidate(QueryFilter("api"))

        #expect(await eventually { items.states.last?.data == "second" && other.states.last?.data == "changed" })
        #expect(source.fetchCount == 2)
        #expect(otherSource.fetchCount == 2)
        items.stop()
        other.stop()
    }

    @Test(arguments: [false, true])
    func returnsOnceTheRefetchesItStartedHaveSettledOnlyWhenItWaitsForThem(waits: Bool) async {
        let store = makeStore()
        let recorder = await observeLoaded(store, query())
        source.isHeld = true
        source.value = "second"
        let (finishedCounts, returned) = AsyncStream<Int>.makeStream()
        let returns = StateRecorder(finishedCounts)

        Task {
            await store.invalidate(QueryFilter("api/items"), waitsForRefetches: waits)
            returned.yield(source.finishedCount)
        }
        #expect(await eventually { source.fetchCount == 2 })
        #expect(await eventually(timeout: 0.2) { !returns.states.isEmpty } == !waits)
        source.release()

        #expect(await eventually { returns.states == [waits ? 2 : 1] })
        #expect(await eventually { recorder.states.last?.data == "second" })
        returns.stop()
        recorder.stop()
    }

    @Test
    func returnsOnceARefetchItStartedFailsAndShowsTheErrorInTheQueryState() async {
        let store = makeStore()
        let recorder = await observeLoaded(store, query())
        source.isHeld = true
        source.error = TestError()

        let invalidation = Task {
            await store.invalidate(QueryFilter("api/items"), waitsForRefetches: true)
            return source.finishedCount
        }
        #expect(await eventually { source.fetchCount == 2 })
        source.release()

        #expect(await invalidation.value == 2)
        #expect(await eventually { recorder.states.last?.error is TestError })
        #expect(recorder.states.last?.data == "first")
        recorder.stop()
    }

    @Test
    func leavesQueriesTheFilterDoesNotMatch() async {
        let store = makeStore()
        let recorder = await observeLoaded(store, query())

        await store.invalidate(QueryFilter("api/items", parameters: ["days": "30"]))
        await store.invalidate(QueryFilter("api/item"))

        #expect(await eventually(timeout: 0.2) { source.fetchCount > 1 } == false)
        #expect(recorder.states.last?.isStale == false)
        recorder.stop()
    }

    @Test
    func refetchesAnInvalidatedQueryWhenItIsNextObservedEvenWhileFresh() async throws {
        let store = makeStore()
        try await store.refetch(query())
        source.value = "second"

        await store.invalidate(QueryFilter("api/items"))
        #expect(source.fetchCount == 1)
        let recorder = StateRecorder(store.observe(query()))

        #expect(await eventually { recorder.states.last?.data == "second" })
        #expect(recorder.states.first?.data == "first")
        #expect(recorder.states.first?.isStale == true)
        #expect(recorder.states.last?.isStale == false)
        recorder.stop()
    }

    @Test
    func refetchesPersistedDataThatWasInvalidatedBeforeItWasRestored() async {
        let first = makeStore()
        await observeLoaded(first, query(persistence: .json)).stop()
        first.close()
        await first.waitForPendingWrites()
        source.value = "second"
        let store = makeStore()

        await store.invalidate(QueryFilter("api/items"))
        let recorder = StateRecorder(store.observe(query(persistence: .json)))

        #expect(await eventually { recorder.states.last?.data == "second" })
        #expect(recorder.states.first?.isStale == true)
        recorder.stop()
    }

    @Test
    func refetchesPersistedDataInvalidatedBeforeARelaunch() async throws {
        let first = makeStore()
        await observeLoaded(first, query(persistence: .json)).stop()
        await observeLoaded(first, query(key: QueryKey("api/other"), source: otherSource, persistence: .json)).stop()
        await first.invalidate(QueryFilter("api/items"))
        first.close()
        await first.waitForPendingWrites()
        source.value = "second"

        let store = makeStore()
        let items = StateRecorder(store.observe(query(persistence: .json)))
        let other = StateRecorder(store.observe(query(key: QueryKey("api/other"), source: otherSource, persistence: .json)))

        #expect(await eventually { items.states.last?.data == "second" })
        #expect(items.states.first?.isStale == true)
        #expect(await eventually { other.states.map(\.data) == ["other"] })
        #expect(otherSource.fetchCount == 1)
        items.stop()
        other.stop()
    }

    @Test
    func supersedesAFetchThatWasRunningWhenInvalidated() async throws {
        let store = makeStore()
        source.isHeld = true
        let superseded = Task { try await store.refetch(query()) }
        #expect(await eventually { source.fetchCount == 1 })
        source.isHeld = false
        source.value = "second"

        await store.invalidate(QueryFilter("api/items"))
        #expect(await eventually { source.finishedCount == 1 })
        source.release()

        #expect(try await superseded.value == "second")
        let recorder = StateRecorder(store.observe(query()))
        #expect(await eventually { recorder.states.last?.data != nil })
        #expect(recorder.states.last?.data == "second")
        #expect(source.fetchCount == 2)
        recorder.stop()
    }

    private func makeStore() -> QueryStore {
        QueryStore(directory: directory, now: { [clock] in clock.now }, isRetryable: { _ in false }, refetchTriggers: [])
    }

    private func query(
        key: QueryKey = QueryKey("api/items", parameters: ["days": "7"]),
        source: TestSource? = nil,
        persistence: QueryPersistence<String>? = nil
    ) -> Query<String> {
        Query(
            key: key,
            policy: QueryPolicy(staleAfter: 60, expiresAfter: 600),
            persistence: persistence,
            fetch: (source ?? self.source).fetch
        )
    }

    private func observeLoaded(_ store: QueryStore, _ query: Query<String>) async -> StateRecorder<QueryState<String>> {
        let recorder = StateRecorder(store.observe(query))
        #expect(await eventually { recorder.states.last?.data != nil && recorder.states.last?.isFetching == false })
        return recorder
    }
}
