import Breeze
import Foundation
import Testing

@MainActor
struct QueryStoreTests {
    private let clock = TestClock()
    private let source = TestSource(value: "first")
    private let directory = FileManager.default.temporaryDirectory
        .appendingPathComponent("query-store-\(UUID().uuidString)", isDirectory: true)

    @Test
    func fetchesWhenNothingIsCachedAndReportsTheFetchUntilDataArrives() async {
        let recorder = StateRecorder(makeStore().observe(query()))

        #expect(await eventually { recorder.states.last?.data == "first" })
        #expect(recorder.states.first?.isLoading == true)
        #expect(recorder.states.last?.isFetching == false)
        #expect(recorder.states.last?.isStale == false)
        recorder.stop()
    }

    @Test
    func servesFreshDataWithoutFetching() async {
        let store = makeStore()
        await loadData(into: store)
        source.value = "second"
        clock.advance(by: 59)

        let recorder = StateRecorder(store.observe(query()))

        #expect(await eventually { recorder.states.map(\.data) == ["first"] })
        #expect(source.fetchCount == 1)
        recorder.stop()
    }

    @Test
    func servesStaleDataWhileRefetchingIt() async {
        let store = makeStore()
        await loadData(into: store)
        source.value = "second"
        clock.advance(by: 60)

        let recorder = StateRecorder(store.observe(query()))

        #expect(await eventually { recorder.states.last?.data == "second" })
        #expect(recorder.states.first?.data == "first")
        #expect(recorder.states.first?.isFetching == true)
        #expect(recorder.states.first?.isStale == true)
        recorder.stop()
    }

    @Test
    func doesNotServeExpiredData() async {
        let store = makeStore()
        await loadData(into: store)
        source.value = "second"
        clock.advance(by: 600)

        let recorder = StateRecorder(store.observe(query()))

        #expect(await eventually { recorder.states.last?.data == "second" })
        #expect(recorder.states.first?.isLoading == true)
        recorder.stop()
    }

    @Test
    func stopsDeliveringDataToAnObserverOnceItExpires() async {
        let store = makeStore()
        let recorder = StateRecorder(store.observe(query()))
        #expect(await eventually { recorder.states.last?.data == "first" })
        clock.advance(by: 600)
        source.error = TestError()

        await #expect(throws: TestError.self) { try await store.refetch(query()) }

        #expect(await eventually { recorder.states.last?.error is TestError })
        #expect(recorder.states.last?.data == nil)
        recorder.stop()
    }

    @Test
    func tellsObserversWhenTheirDataBecomesStaleWithoutRefetching() async {
        let store = makeStore()
        let query = query(policy: QueryPolicy(staleAfter: 0.2, expiresAfter: 600))
        let recorder = StateRecorder(store.observe(query))
        #expect(await eventually { recorder.states.last?.data == "first" })
        #expect(recorder.states.last?.isStale == false)

        clock.advance(by: 1)

        #expect(await eventually { recorder.states.last?.isStale == true })
        #expect(recorder.states.last?.data == "first")
        #expect(source.fetchCount == 1)
        recorder.stop()
    }

    @Test
    func refetchesForObserversWhenTheirDataExpires() async {
        let store = makeStore()
        let query = query(policy: QueryPolicy(staleAfter: 0.1, expiresAfter: 0.2))
        let recorder = StateRecorder(store.observe(query))
        #expect(await eventually { recorder.states.last?.data == "first" })
        source.value = "second"

        clock.advance(by: 1)

        #expect(await eventually { recorder.states.last?.data == "second" })
        #expect(recorder.states.contains { $0.isLoading })
        #expect(source.fetchCount == 2)
        recorder.stop()
    }

    @Test
    func dropsDataThatExpiresWhileTheRefreshItsSubscriptionStartedIsRunning() async throws {
        let store = makeStore()
        let query = query(policy: QueryPolicy(staleAfter: 0.1, expiresAfter: 0.4))
        let loading = StateRecorder(store.observe(query))
        #expect(await eventually { loading.states.last?.data == "first" && loading.states.last?.isFetching == false })
        loading.stop()
        clock.advance(by: 0.2)
        source.isHeld = true
        source.value = "second"

        let recorder = StateRecorder(store.observe(query))
        #expect(await eventually { recorder.states.last?.data == "first" && recorder.states.last?.isFetching == true })
        clock.advance(by: 1)

        #expect(await eventually { recorder.states.last?.isLoading == true })
        source.release()
        #expect(await eventually { recorder.states.last?.data == "second" })
        recorder.stop()
    }

    @Test
    func dropsDataThatExpiresWhileItsRefetchIsStillRunning() async throws {
        let store = makeStore()
        let query = query(policy: QueryPolicy(staleAfter: 0.1, expiresAfter: 0.2))
        let recorder = StateRecorder(store.observe(query))
        #expect(await eventually { recorder.states.last?.data == "first" })
        source.isHeld = true
        source.value = "second"
        let refetch = Task { try await store.refetch(query) }
        #expect(await eventually { source.fetchCount == 2 })
        let joining = StateRecorder(store.observe(query))
        #expect(await eventually { joining.states.last?.data == "first" })

        clock.advance(by: 1)

        #expect(await eventually { recorder.states.last?.isLoading == true })
        source.release()
        #expect(try await refetch.value == "second")
        #expect(await eventually { recorder.states.last?.data == "second" })
        recorder.stop()
        joining.stop()
    }

    @Test
    func keepsObserversUpdatedWithLaterFetches() async throws {
        let store = makeStore()
        let first = StateRecorder(store.observe(query()))
        let second = StateRecorder(store.observe(query()))
        #expect(await eventually { first.states.last?.data == "first" && second.states.last?.data == "first" })
        source.value = "second"

        try await store.refetch(query())

        #expect(await eventually { first.states.last?.data == "second" && second.states.last?.data == "second" })
        #expect(source.fetchCount == 2)
        first.stop()
        second.stop()
    }

    @Test
    func sharesOneFetchBetweenObserversOfTheSameKey() async {
        let store = makeStore()
        source.isHeld = true
        let first = StateRecorder(store.observe(query()))
        let second = StateRecorder(store.observe(query()))
        #expect(await eventually { first.states.last?.isLoading == true && second.states.last?.isLoading == true })

        source.release()

        #expect(await eventually { first.states.last?.data == "first" && second.states.last?.data == "first" })
        #expect(source.fetchCount == 1)
        first.stop()
        second.stop()
    }

    @Test
    func keepsDataAndReportsTheErrorWhenARefetchFails() async {
        let store = makeStore()
        let recorder = StateRecorder(store.observe(query()))
        #expect(await eventually { recorder.states.last?.data == "first" })
        source.error = TestError()

        await #expect(throws: TestError.self) { try await store.refetch(query()) }

        #expect(await eventually { recorder.states.last?.error is TestError })
        #expect(recorder.states.last?.data == "first")
        #expect(recorder.states.last?.isFetching == false)
        recorder.stop()
    }

    @Test
    func retriesAFailedFirstFetchForTheNextObserver() async {
        let store = makeStore()
        source.error = TestError()
        let failed = StateRecorder(store.observe(query()))
        #expect(await eventually { failed.states.last?.error is TestError })
        #expect(failed.states.last?.data == nil)
        failed.stop()
        source.error = nil

        let retried = StateRecorder(store.observe(query()))

        #expect(await eventually { retried.states.last?.data == "first" })
        #expect(retried.states.last?.error == nil)
        retried.stop()
    }

    @Test
    func refetchStartsANewRequestAndDiscardsTheOneItSupersedes() async throws {
        let store = makeStore()
        source.isHeld = true
        let recorder = StateRecorder(store.observe(query()))
        #expect(await eventually { source.fetchCount == 1 })
        source.isHeld = false
        source.value = "second"

        #expect(try await store.refetch(query()) == "second")
        source.release()

        #expect(await eventually { source.finishedCount == 2 })
        #expect(await eventually(timeout: 0.3) { recorder.states.contains { $0.data == "first" } } == false)
        #expect(recorder.states.last?.data == "second")
        #expect(source.fetchCount == 2)
        recorder.stop()
    }

    @Test
    func doesNotLetARequestFromAnEarlierEntryOverwriteANewerResult() async throws {
        let store = makeStore()
        source.isHeld = true
        let superseded = Task { try await store.refetch(query()) }
        #expect(await eventually { source.fetchCount == 1 })
        source.isHeld = false
        source.error = TestError()
        await #expect(throws: TestError.self) { try await store.refetch(query()) }
        source.error = nil
        source.value = "third"
        #expect(try await store.refetch(query()) == "third")

        source.release()

        #expect(try await superseded.value == "third")
        let recorder = StateRecorder(store.observe(query()))
        #expect(await eventually { recorder.states.last?.data != nil })
        #expect(recorder.states.last?.data == "third")
        recorder.stop()
    }

    @Test
    func releasesAnUnobservedEntryOnceItExpires() async {
        let store = makeStore()
        let payloads = PayloadSource()
        let query = Query(key: QueryKey("api/payload"), policy: QueryPolicy(staleAfter: 0.05, expiresAfter: 0.1), fetch: payloads.fetch)
        for await state in store.observe(query) where state.data != nil {
            break
        }
        #expect(payloads.lastPayload != nil)

        clock.advance(by: 1)

        #expect(await eventually { payloads.lastPayload == nil })
    }

    @Test
    func cachesAFetchWhoseObserverStoppedObserving() async {
        let store = makeStore()
        source.isHeld = true
        let recorder = StateRecorder(store.observe(query()))
        #expect(await eventually { source.fetchCount == 1 })

        recorder.stop()
        source.release()
        #expect(await eventually { source.finishedCount == 1 })

        let next = StateRecorder(store.observe(query()))
        #expect(await eventually { next.states.map(\.data) == ["first"] })
        #expect(source.fetchCount == 1)
        next.stop()
    }

    @Test
    func restoresPersistedDataInAnotherStore() async {
        await loadPersistedData()
        source.value = "second"

        let recorder = StateRecorder(makeStore().observe(query(persistence: .json)))

        #expect(await eventually { recorder.states.map(\.data) == ["first"] })
        #expect(source.fetchCount == 1)
        recorder.stop()
    }

    @Test
    func returnsTheResultOfARefetchWhosePolicyKeepsNothing() async throws {
        let store = makeStore()

        #expect(try await store.refetch(query(policy: QueryPolicy(staleAfter: 0, expiresAfter: 0))) == "first")
    }

    @Test
    func keepsQueriesWithoutPersistenceInMemoryOnly() async {
        let store = makeStore()

        await loadData(into: store)
        await loadData(into: store, key: QueryKey("api/other"), persistence: .json)
        store.close()
        await store.waitForPendingWrites()

        let restoring = makeStore()
        #expect(restoring.data(for: query(persistence: .json)) == nil)
        #expect(restoring.data(for: query(key: QueryKey("api/other"), persistence: .json)) == "first")
    }

    @Test
    func doesNotRewriteUnchangedDataWhileItsPersistedCopyIsFresh() async throws {
        let store = makeStore()
        await loadData(into: store, persistence: .json)
        await store.waitForPendingWrites()
        try FileManager.default.removeItem(at: directory)

        try await store.refetch(query(persistence: .json))
        await loadData(into: store, key: QueryKey("api/other"), persistence: .json)
        store.close()
        await store.waitForPendingWrites()

        let restoring = makeStore()
        #expect(restoring.data(for: query(persistence: .json)) == nil)
        #expect(restoring.data(for: query(key: QueryKey("api/other"), persistence: .json)) == "first")
        #expect(source.fetchCount == 3)
    }

    @Test
    func keepsKeysWithDifferentParametersApart() async {
        let store = makeStore()
        let joined = QueryKey("items", parameters: ["a": "1&b=2"])
        let separate = QueryKey("items", parameters: ["a": "1", "b": "2"])
        await loadData(into: store, key: joined, persistence: .json)
        await store.waitForPendingWrites()
        source.value = "second"

        let recorder = StateRecorder(makeStore().observe(query(key: separate, persistence: .json)))

        #expect(await eventually { recorder.states.last?.data == "second" })
        #expect(source.fetchCount == 2)
        recorder.stop()
    }

    @Test
    func removesExpiredPersistedDataWhenAStoreOpens() async {
        await loadPersistedData()
        #expect(fileCount() == 1)
        clock.advance(by: 600)

        let reopened = makeStore()
        await reopened.waitForPendingWrites()

        #expect(fileCount() == 0)
    }

    @Test
    func doesNotPersistAFetchThatFinishesAfterClosing() async {
        let store = makeStore()
        source.isHeld = true
        let recorder = StateRecorder(store.observe(query(persistence: .json)))
        #expect(await eventually { source.fetchCount == 1 })

        store.close()

        await store.waitForPendingWrites()
        source.release()

        #expect(await eventually { recorder.isFinished })
        #expect(await eventually { source.finishedCount == 1 })
        await store.waitForPendingWrites()
        #expect(makeStore().data(for: query(persistence: .json)) == nil)
    }

    @Test
    func readsPersistedDataAtOnceWithoutFetching() async {
        await loadPersistedData()
        source.value = "second"

        let restored = makeStore().data(for: query(persistence: .json))

        #expect(restored == "first")
        #expect(source.fetchCount == 1)
    }

    @Test
    func readsTheOptimisticValueOfAQueryUntilItsMutationFails() async {
        let store = makeStore()
        await loadData(into: store)
        let gate = Gate()
        let mutation = Task {
            try await store.mutate(Mutation(optimisticUpdates: [QueryUpdate(QueryFilter("api/items"), as: String.self) { _ in "optimistic" }]) {
                await gate.wait()
                throw TestError()
            })
        }
        #expect(await eventually { gate.isWaiting })
        let whileRunning = store.data(for: query())

        gate.open()
        _ = try? await mutation.value

        #expect(whileRunning == "optimistic")
        #expect(store.data(for: query()) == "first")
    }

    @Test
    func keepsADurableQueryWhenTheSystemPurgesTheCacheDirectory() async throws {
        let durableDirectory = directory.appendingPathComponent("durable", isDirectory: true)
        let cacheDirectory = directory.appendingPathComponent("cache", isDirectory: true)
        let store = makeStore(directory: cacheDirectory, durableDirectory: durableDirectory)
        await loadData(into: store, persistence: .json(storage: .durable))
        await loadData(into: store, key: QueryKey("api/other"), persistence: .json)
        store.close()
        await store.waitForPendingWrites()
        try FileManager.default.removeItem(at: cacheDirectory)
        source.value = "second"

        let restoring = makeStore(directory: cacheDirectory, durableDirectory: durableDirectory)

        #expect(restoring.data(for: query(persistence: .json(storage: .durable))) == "first")
        #expect(restoring.data(for: query(key: QueryKey("api/other"), persistence: .json)) == nil)
    }

    @Test
    func removingAQueryForgetsItsDataInMemoryAndOnDisk() async throws {
        let durableDirectory = directory.appendingPathComponent("durable", isDirectory: true)
        let store = makeStore(durableDirectory: durableDirectory)
        await loadData(into: store, persistence: .json)
        await loadData(into: store, key: QueryKey("api/items", parameters: ["days": "30"]), persistence: .json(storage: .durable))

        await store.remove(QueryFilter("api/items"))
        source.value = "second"

        let restoring = makeStore(durableDirectory: durableDirectory)
        #expect(store.data(for: query(persistence: .json)) == nil)
        #expect(restoring.data(for: query(persistence: .json)) == nil)
        #expect(restoring.data(for: query(key: QueryKey("api/items", parameters: ["days": "30"]), persistence: .json(storage: .durable))) == nil)
        #expect(try await store.fetch(query(persistence: .json), ifStale: .refetchInBackground) == "second")
    }

    @Test
    func removingAnObservedQueryLeavesItsObserversEmptyUntilItIsLoadedAgain() async throws {
        let store = makeStore()
        let loaded = StateRecorder(store.observe(query()))
        #expect(await eventually { loaded.states.last?.data == "first" })
        source.isHeld = true
        let loading = StateRecorder(store.observe(query(key: QueryKey("api/other"))))
        #expect(await eventually { loading.states.last?.isLoading == true })

        await store.remove(QueryFilter("api"))

        #expect(await eventually { loaded.states.last?.data == nil && loaded.states.last?.isFetching == false })
        #expect(await eventually { loading.states.last?.isFetching == false })
        #expect(loading.states.last?.data == nil)
        #expect(loading.states.last?.error == nil)
        source.release()
        #expect(await eventually { source.finishedCount == 2 })
        #expect(await eventually(timeout: 0.2) { loading.states.last?.data != nil || loaded.states.last?.data != nil } == false)
        #expect(source.fetchCount == 2)
        source.value = "second"
        await store.invalidate(QueryFilter("api/items"))
        #expect(await eventually { loaded.states.last?.data == "second" })
        store.setData("set", for: query(key: QueryKey("api/other")))
        #expect(await eventually { loading.states.last?.data == "set" })
        await store.invalidate(QueryFilter("api/other"))
        #expect(await eventually { loading.states.last?.data == "second" })
        #expect(source.fetchCount == 4)
        loaded.stop()
        loading.stop()
    }

    @Test
    func aClosedStoreServesRequestsWithoutKeepingAnything() async throws {
        let store = makeStore()
        await loadData(into: store, persistence: .json)
        store.close()
        source.value = "second"

        let observer = StateRecorder(store.observe(query(persistence: .json)))
        store.setData("set", for: query(persistence: .json))

        #expect(await eventually { observer.isFinished })
        #expect(observer.states.isEmpty)
        #expect(try await store.fetch(query(persistence: .json), ifStale: .awaitRefetch) == "second")
        #expect(try await store.refetch(query(persistence: .json)) == "second")
        #expect(source.fetchCount == 3)
        await store.waitForPendingWrites()
        #expect(makeStore().data(for: query(persistence: .json)) == "first")
    }

    private func makeStore(directory: URL? = nil, durableDirectory: URL? = nil) -> QueryStore {
        QueryStore(
            directory: directory ?? self.directory,
            durableDirectory: durableDirectory,
            now: { [clock] in clock.now },
            isRetryable: { _ in false },
            refetchTriggers: []
        )
    }

    private func query(
        key: QueryKey = QueryKey("api/items", parameters: ["days": "7"]),
        policy: QueryPolicy = QueryPolicy(staleAfter: 60, expiresAfter: 600),
        persistence: QueryPersistence<String>? = nil
    ) -> Query<String> {
        Query(key: key, policy: policy, persistence: persistence, fetch: source.fetch)
    }

    private func loadData(
        into store: QueryStore,
        key: QueryKey = QueryKey("api/items", parameters: ["days": "7"]),
        persistence: QueryPersistence<String>? = nil
    ) async {
        let recorder = StateRecorder(store.observe(query(key: key, persistence: persistence)))
        #expect(await eventually { recorder.states.last?.data != nil && recorder.states.last?.isFetching == false })
        recorder.stop()
    }

    private func loadPersistedData() async {
        let store = makeStore()
        await loadData(into: store, persistence: .json)
        await store.waitForPendingWrites()
    }

    private func fileCount() -> Int {
        (try? FileManager.default.contentsOfDirectory(atPath: directory.path).count) ?? 0
    }
}

private final class Payload: Equatable, Sendable {
    static func == (lhs: Payload, rhs: Payload) -> Bool {
        lhs === rhs
    }
}

@MainActor
private final class PayloadSource {
    weak var lastPayload: Payload?

    nonisolated var fetch: @Sendable () async throws -> Payload {
        { await self.next() }
    }

    private func next() -> Payload {
        let payload = Payload()
        lastPayload = payload
        return payload
    }
}

