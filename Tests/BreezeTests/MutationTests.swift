import Breeze
import Foundation
import Testing

@MainActor
struct MutationTests {
    private let clock = TestClock()
    private let source = TestSource(value: "first")
    private let directory = FileManager.default.temporaryDirectory
        .appendingPathComponent("mutation-\(UUID().uuidString)", isDirectory: true)

    @Test
    func showsAnOptimisticUpdateWhileTheMutationRunsAndKeepsItOnceItSucceeds() async throws {
        let store = makeStore()
        let recorder = await observeLoaded(store)
        let gate = Gate()

        let mutation = Task { try await store.mutate(appending("!", gate: gate)) }

        #expect(await eventually { recorder.states.last?.data == "first!" })
        gate.open()
        #expect(try await mutation.value == "done")
        #expect(await eventually(timeout: 0.2) { recorder.states.last?.data != "first!" } == false)
        #expect(source.fetchCount == 1)
        recorder.stop()
    }

    @Test
    func rollsBackOnlyTheUpdateOfTheMutationThatFailed() async throws {
        let store = makeStore()
        let recorder = await observeLoaded(store)
        let failing = Gate()
        let succeeding = Gate()
        let failed = Task { try await store.mutate(appending("a", gate: failing, fails: true)) }
        #expect(await eventually { recorder.states.last?.data == "firsta" })
        let succeeded = Task { try await store.mutate(appending("b", gate: succeeding)) }
        #expect(await eventually { recorder.states.last?.data == "firstab" })

        failing.open()

        await #expect(throws: TestError.self) { try await failed.value }
        #expect(await eventually { recorder.states.last?.data == "firstb" })
        succeeding.open()
        _ = try await succeeded.value
        #expect(recorder.states.last?.data == "firstb")
        recorder.stop()
    }

    @Test
    func keepsAnOptimisticUpdateOverDataFetchedWhileTheMutationRuns() async throws {
        let store = makeStore()
        let recorder = await observeLoaded(store)
        let gate = Gate()
        let mutation = Task { try await store.mutate(appending("!", gate: gate, fails: true)) }
        #expect(await eventually { recorder.states.last?.data == "first!" })
        source.value = "second"

        try await store.refetch(query())

        #expect(await eventually { recorder.states.last?.data == "second!" })
        gate.open()
        await #expect(throws: TestError.self) { try await mutation.value }
        #expect(await eventually { recorder.states.last?.data == "second" })
        recorder.stop()
    }

    @Test
    func appliesAPendingOptimisticUpdateToAQueryObservedAfterItStarted() async throws {
        let store = makeStore()
        let gate = Gate()
        let mutation = Task { try await store.mutate(appending("!", gate: gate)) }
        #expect(await eventually { gate.isWaiting })

        let recorder = StateRecorder(store.observe(query()))

        #expect(await eventually { recorder.states.last?.data == "first!" })
        gate.open()
        _ = try await mutation.value
        recorder.stop()
    }

    @Test(arguments: [false, true])
    func invalidatesTheGivenQueriesOnceTheMutationSettles(fails: Bool) async throws {
        let store = makeStore()
        let recorder = await observeLoaded(store)
        source.value = "second"

        _ = try? await store.mutate(Mutation(invalidates: [QueryFilter("api/items")]) {
            if fails { throw TestError() }
        })

        #expect(await eventually { recorder.states.last?.data == "second" })
        #expect(source.fetchCount == 2)
        recorder.stop()
    }

    @Test(arguments: [false, true], [false, true])
    func returnsAfterTheRefetchesItsInvalidationsStartOnlyWhenItWaitsForThem(waits: Bool, fails: Bool) async throws {
        let store = makeStore()
        let recorder = await observeLoaded(store)
        source.isHeld = true
        source.value = "second"
        let (finishedCounts, returned) = AsyncStream<Int>.makeStream()
        let returns = StateRecorder(finishedCounts)

        Task {
            _ = try? await store.mutate(Mutation(invalidates: [QueryFilter("api/items")], waitsForRefetches: waits) {
                if fails { throw TestError() }
            })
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
    func returnsTheResultOfASucceededMutationWhoseRefetchFails() async throws {
        let store = makeStore()
        let recorder = await observeLoaded(store)
        source.error = TestError()

        let result = try await store.mutate(Mutation(invalidates: [QueryFilter("api/items")], waitsForRefetches: true) {
            "done"
        })

        #expect(result == "done")
        #expect(source.finishedCount == 2)
        #expect(await eventually { recorder.states.last?.error is TestError })
        recorder.stop()
    }

    @Test
    func persistsTheUpdateOfASucceededMutationToBeConfirmedAfterARelaunch() async throws {
        let store = makeStore()
        let recorder = await observeLoaded(store, persistence: .json)
        recorder.stop()

        _ = try await store.mutate(appending("!"))
        store.close()
        await store.waitForPendingWrites()
        source.value = "server"

        let restored = StateRecorder(makeStore().observe(query(persistence: .json)))
        #expect(await eventually { restored.states.last?.data == "server" })
        #expect(restored.states.first?.data == "first!")
        #expect(restored.states.first?.isStale == true)
        #expect(source.fetchCount == 2)
        restored.stop()
    }

    @Test
    func commitsAnUpdateToDataRestoredFromDiskWhileTheMutationRan() async throws {
        let first = makeStore()
        await observeLoaded(first, persistence: .json).stop()
        first.close()
        await first.waitForPendingWrites()
        let store = makeStore()
        let gate = Gate()
        let mutation = Task { try await store.mutate(appending("!", gate: gate)) }
        #expect(await eventually { gate.isWaiting })
        let recorder = StateRecorder(store.observe(query(persistence: .json)))
        #expect(await eventually { recorder.states.last?.data == "first!" })

        gate.open()

        _ = try await mutation.value
        #expect(await eventually(timeout: 0.2) { recorder.states.last?.data != "first!" } == false)
        #expect(source.fetchCount == 1)
        recorder.stop()
    }

    @Test
    func refetchesAQueryOnceWhenTheMutationUpdatesAndInvalidatesItWhileItLoads() async throws {
        let store = makeStore()
        let recorder = await observeLoaded(store)
        source.isHeld = true
        let earlier = Task { try await store.refetch(query()) }
        #expect(await eventually { source.fetchCount == 2 })
        source.isHeld = false
        source.value = "first!"
        let filter = QueryFilter("api/items")
        let update = QueryUpdate(filter, as: String.self) { $0 + "!" }

        _ = try await store.mutate(Mutation(optimisticUpdates: [update], invalidates: [filter]) {})
        #expect(await eventually { source.finishedCount == 1 })
        source.release()

        #expect(try await earlier.value == "first!")
        #expect(await eventually { recorder.states.last?.data == "first!" && recorder.states.last?.isFetching == false })
        #expect(source.fetchCount == 3)
        recorder.stop()
    }

    @Test
    func updatesOnlyQueriesThatMatchTheFilterAndHoldTheGivenType() async throws {
        let store = makeStore()
        let matching = await observeLoaded(store)
        let other = await observeLoaded(store, key: QueryKey("api/other"))
        let gate = Gate()
        let updates = [
            QueryUpdate(QueryFilter("api/items"), as: String.self) { $0 + "!" },
            QueryUpdate(QueryFilter("api/items"), as: Int.self) { $0 + 1 }
        ]

        let mutation = Task { try await store.mutate(Mutation(optimisticUpdates: updates) { await gate.wait() }) }

        #expect(await eventually { matching.states.last?.data == "first!" })
        #expect(other.states.last?.data == "first")
        gate.open()
        try await mutation.value
        matching.stop()
        other.stop()
    }

    @Test
    func keepsShowingTheUpdateOverDataFetchedWhileTheMutationRanUntilItsRefetchReturns() async throws {
        let store = makeStore()
        let recorder = await observeLoaded(store)
        let gate = Gate()
        let mutation = Task { try await store.mutate(appending("!", gate: gate)) }
        #expect(await eventually { recorder.states.last?.data == "first!" })
        source.value = "first!"
        try await store.refetch(query())
        #expect(await eventually { recorder.states.last?.data == "first!!" })
        source.value = "server"
        let shownBeforeSettling = recorder.states.count

        gate.open()

        _ = try await mutation.value
        #expect(await eventually { recorder.states.last?.data == "server" })
        #expect(recorder.states.dropFirst(shownBeforeSettling).map(\.data).allSatisfy { (data: String?) in data == "first!!" || data == "server" })
        #expect(source.fetchCount == 3)
        recorder.stop()
    }

    @Test
    func refetchesAQueryWhoseFetchStartedBeforeTheMutationSucceeded() async throws {
        let store = makeStore()
        let recorder = await observeLoaded(store)
        source.isHeld = true
        let earlier = Task { try await store.refetch(query()) }
        #expect(await eventually { source.fetchCount == 2 })
        source.isHeld = false
        source.value = "first!"

        _ = try await store.mutate(appending("!"))
        #expect(await eventually { source.finishedCount == 1 })
        source.release()

        #expect(try await earlier.value == "first!")
        #expect(await eventually { recorder.states.last?.isFetching == false })
        #expect(recorder.states.last?.data == "first!")
        #expect(source.fetchCount == 3)
        recorder.stop()
    }

    private func makeStore() -> QueryStore {
        QueryStore(directory: directory, now: { [clock] in clock.now }, isRetryable: { _ in false }, refetchTriggers: [])
    }

    private func query(
        key: QueryKey = QueryKey("api/items", parameters: ["days": "7"]),
        persistence: QueryPersistence<String>? = nil
    ) -> Query<String> {
        Query(key: key, policy: QueryPolicy(staleAfter: 60, expiresAfter: 600), persistence: persistence, fetch: source.fetch)
    }

    @Test
    func aClosedStoreStillSendsAnUnscopedMutation() async throws {
        let store = makeStore()
        store.close()
        let attempts = MutationAttempts()

        let result = try await store.mutate(Mutation {
            await attempts.record()
            return "sent"
        })

        #expect(result == "sent")
        #expect(await attempts.count == 1)
    }

    private func appending(_ suffix: String, gate: Gate? = nil, fails: Bool = false) -> Mutation<String> {
        Mutation(optimisticUpdates: [QueryUpdate(QueryFilter("api/items"), as: String.self) { $0 + suffix }]) {
            await gate?.wait()
            if fails { throw TestError() }
            return "done"
        }
    }

    private func observeLoaded(
        _ store: QueryStore,
        key: QueryKey = QueryKey("api/items", parameters: ["days": "7"]),
        persistence: QueryPersistence<String>? = nil
    ) async -> StateRecorder<QueryState<String>> {
        let recorder = StateRecorder(store.observe(query(key: key, persistence: persistence)))
        #expect(await eventually { recorder.states.last?.data != nil && recorder.states.last?.isFetching == false })
        return recorder
    }
}

private actor MutationAttempts {
    private(set) var count = 0

    func record() {
        count += 1
    }
}
