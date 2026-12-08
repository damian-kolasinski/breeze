import Breeze
import Foundation
import Testing

@MainActor
struct QueryFetchTests {
    private let clock = TestClock()
    private let source = TestSource(value: "fetched")
    private let directory = FileManager.default.temporaryDirectory
        .appendingPathComponent("query-fetch-\(UUID().uuidString)", isDirectory: true)

    @Test
    func returnsFreshDataWithoutFetching() async throws {
        let store = makeStore()
        store.setData("cached", for: query())
        clock.advance(by: 59)

        let value = try await store.fetch(query(), ifStale: .awaitRefetch)

        #expect(value == "cached")
        #expect(source.fetchCount == 0)
    }

    @Test
    func fetchesWhenNothingIsCached() async throws {
        let value = try await makeStore().fetch(query(), ifStale: .awaitRefetch)

        #expect(value == "fetched")
        #expect(source.fetchCount == 1)
    }

    @Test
    func joinsTheRunningFetchInsteadOfReturningStaleData() async throws {
        let store = makeStore()
        store.setData("cached", for: query())
        clock.advance(by: 60)
        source.isHeld = true
        let refetch = Task { try await store.refetch(query()) }
        let read = Task { try await store.fetch(query(), ifStale: .awaitRefetch) }
        #expect(await eventually { source.fetchCount == 1 })

        source.release()

        #expect(try await read.value == "fetched")
        #expect(try await refetch.value == "fetched")
        #expect(source.fetchCount == 1)
    }

    @Test
    func throwsWhenTheFetchFailsEvenWithStaleDataCached() async {
        let store = makeStore()
        store.setData("cached", for: query())
        clock.advance(by: 60)
        source.error = TestError()

        await #expect(throws: TestError.self) { try await store.fetch(query(), ifStale: .awaitRefetch) }
        await #expect(throws: TestError.self) { try await store.fetch(query(), ifStale: .awaitRefetch) }
        #expect(source.fetchCount == 2)
    }

    @Test
    func sharesOneFetchBetweenReadersThatArriveTogether() async throws {
        let store = makeStore()
        let query = query(policy: QueryPolicy(staleAfter: 0, expiresAfter: 600))
        source.isHeld = true
        let first = Task { try await store.fetch(query, ifStale: .awaitRefetch) }
        let second = Task { try await store.fetch(query, ifStale: .awaitRefetch) }
        #expect(await eventually { source.fetchCount == 1 })

        source.release()

        #expect(try await first.value == "fetched")
        #expect(try await second.value == "fetched")
        #expect(source.fetchCount == 1)
    }

    @Test
    func returnsStaleDataAtOnceAndRefreshesItInTheBackgroundWhenAsked() async throws {
        let store = makeStore()
        store.setData("cached", for: query())
        clock.advance(by: 60)
        source.isHeld = true

        let stale = try await store.fetch(query(), ifStale: .refetchInBackground)

        #expect(stale == "cached")
        #expect(await eventually { source.fetchCount == 1 })
        source.release()
        #expect(await eventually { source.finishedCount == 1 })
        #expect(try await store.fetch(query(), ifStale: .awaitRefetch) == "fetched")
        #expect(source.fetchCount == 1)
    }

    @Test
    func returnsPersistedDataWithoutFetchingInAnotherStore() async throws {
        let store = makeStore()
        try await store.refetch(query(persistence: .json))
        await store.waitForPendingWrites()
        source.value = "second"

        let value = try await makeStore().fetch(query(persistence: .json), ifStale: .awaitRefetch)

        #expect(value == "fetched")
        #expect(source.fetchCount == 1)
    }

    private func makeStore() -> QueryStore {
        QueryStore(directory: directory, now: { [clock] in clock.now }, isRetryable: { _ in false }, refetchTriggers: [])
    }

    private func query(
        policy: QueryPolicy = QueryPolicy(staleAfter: 60, expiresAfter: 600),
        persistence: QueryPersistence<String>? = nil
    ) -> Query<String> {
        Query(key: QueryKey("api/items"), policy: policy, persistence: persistence, fetch: source.fetch)
    }
}
