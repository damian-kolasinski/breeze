import Breeze
import Foundation
import Testing

@MainActor
struct QueryRetryTests {
    private let clock = TestClock()
    private let source = TestSource(value: "first")
    private let sleeper = TestSleeper()
    private let directory = FileManager.default.temporaryDirectory
        .appendingPathComponent("query-retry-\(UUID().uuidString)", isDirectory: true)

    @Test
    func backsOffExponentiallyUpToTheMaximumDelay() {
        let retry = QueryRetry(retries: 6, initialDelay: 1, maximumDelay: 30)

        #expect((0 ..< 6).map(retry.delay(afterFailure:)) == [1, 2, 4, 8, 16, 30])
    }

    @Test
    func retriesAFailedFetchAndRecordsOnlyTheLastFailureWhileStayingFetching() async {
        let store = makeStore()
        source.error = TestError()

        let recorder = StateRecorder(store.observe(query()))

        #expect(await eventually { recorder.states.last?.isFetching == false })
        #expect(source.fetchCount == 4)
        #expect(sleeper.delays == [1, 2, 4])
        #expect(recorder.states.dropLast().allSatisfy { $0.isFetching && $0.error == nil })
        #expect(recorder.states.last?.error is TestError)
        recorder.stop()
    }

    @Test
    func aRetryThatSucceedsClearsTheErrorOfAnEarlierFailure() async throws {
        let store = makeStore()
        source.error = TestError()
        let recorder = StateRecorder(store.observe(query()))
        #expect(await eventually { recorder.states.last?.error != nil && recorder.states.last?.isFetching == false })
        sleeper.isHeld = true

        let refetch = Task { try await store.refetch(query()) }
        #expect(await eventually { sleeper.delays.count == 4 })
        source.error = nil
        source.value = "second"
        sleeper.release()

        #expect(try await refetch.value == "second")
        #expect(await eventually { recorder.states.last?.data == "second" && recorder.states.last?.error == nil })
        #expect(source.fetchCount == 6)
        recorder.stop()
    }

    @Test
    func usesTheRetriesAndDelaysTheQueryConfigures() async {
        let store = makeStore()
        source.error = TestError()

        await #expect(throws: TestError.self) {
            try await store.refetch(query(retry: QueryRetry(retries: 1, initialDelay: 0.5, maximumDelay: 0.5)))
        }

        #expect(source.fetchCount == 2)
        #expect(sleeper.delays == [0.5])
    }

    @Test
    func aNewerFetchCancelsTheRetriesOfTheFetchItSupersedes() async throws {
        let store = makeStore()
        source.error = TestError()
        sleeper.isHeld = true
        let superseded = Task { try await store.refetch(query()) }
        #expect(await eventually { sleeper.delays == [1] })
        source.error = nil
        source.value = "second"

        let newer = try await store.refetch(query())
        sleeper.release()

        #expect(newer == "second")
        #expect(try await superseded.value == "second")
        #expect(await eventually(timeout: 0.2) { source.fetchCount > 2 } == false)
        #expect(sleeper.delays == [1])
    }

    @Test
    func anInvalidationCancelsTheRetriesOfTheFetchItReplaces() async {
        let store = makeStore()
        let recorder = StateRecorder(store.observe(query()))
        #expect(await eventually { recorder.states.last?.data == "first" })
        source.error = TestError()
        sleeper.isHeld = true
        _ = Task { try await store.refetch(query()) }
        #expect(await eventually { sleeper.delays == [1] })
        source.error = nil
        source.value = "second"

        await store.invalidate(QueryFilter("api/items"))
        sleeper.release()

        #expect(await eventually { recorder.states.last?.data == "second" })
        #expect(await eventually(timeout: 0.2) { source.fetchCount > 3 } == false)
        #expect(sleeper.delays == [1])
        recorder.stop()
    }

    @Test
    func anInvalidationThatWaitsForItsRefetchesWaitsThroughTheirRetries() async {
        let store = makeStore()
        let recorder = StateRecorder(store.observe(query()))
        #expect(await eventually { recorder.states.last?.data == "first" })
        source.error = TestError()
        source.value = "second"
        sleeper.isHeld = true
        let (fetchCounts, returned) = AsyncStream<Int>.makeStream()
        let returns = StateRecorder(fetchCounts)

        Task {
            await store.invalidate(QueryFilter("api/items"), waitsForRefetches: true)
            returned.yield(source.fetchCount)
        }
        #expect(await eventually { sleeper.delays == [1] })
        #expect(await eventually(timeout: 0.2) { !returns.states.isEmpty } == false)
        source.error = nil
        sleeper.release()

        #expect(await eventually { returns.states == [3] })
        #expect(await eventually { recorder.states.last?.data == "second" })
        returns.stop()
        recorder.stop()
    }

    @Test
    func closingTheStoreStopsTheRetriesOfARunningFetch() async {
        let store = makeStore()
        source.error = TestError()
        sleeper.isHeld = true
        let refetch = Task { try await store.refetch(query()) }
        #expect(await eventually { sleeper.delays == [1] })

        store.close()
        sleeper.release()

        await #expect(throws: CancellationError.self) { try await refetch.value }
        #expect(await eventually(timeout: 0.2) { source.fetchCount > 1 } == false)
        #expect(sleeper.delays == [1])
    }

    @Test
    func doesNotRetryAnErrorTheStoreDoesNotConsiderRetryable() async {
        let store = makeStore(isRetryable: { !($0 is NonRetryableError) })
        source.error = NonRetryableError()

        await #expect(throws: NonRetryableError.self) { try await store.refetch(query()) }

        #expect(source.fetchCount == 1)
        #expect(sleeper.delays.isEmpty)
    }

    @Test
    func retriesAnyErrorButCancellationByDefault() {
        #expect(QueryRetry.isRetryable(TestError()))
        #expect(QueryRetry.isRetryable(URLError(.notConnectedToInternet)))
        #expect(!QueryRetry.isRetryable(CancellationError()))
        #expect(!QueryRetry.isRetryable(URLError(.cancelled)))
    }

    @Test
    func aMutationRunsItsRequestOnceEvenWhenItFails() async {
        let store = makeStore()
        let attempts = AttemptCounter()

        await #expect(throws: TestError.self) {
            try await store.mutate(Mutation<Void> {
                await attempts.increment()
                throw TestError()
            })
        }

        #expect(await attempts.count == 1)
        #expect(sleeper.delays.isEmpty)
    }

    private func makeStore(isRetryable: @escaping @Sendable (any Error) -> Bool = QueryRetry.isRetryable) -> QueryStore {
        QueryStore(directory: directory, now: { [clock] in clock.now }, sleep: sleeper.sleep, isRetryable: isRetryable, refetchTriggers: [])
    }

    private func query(retry: QueryRetry = .standard) -> Query<String> {
        Query(key: QueryKey("api/items"), policy: QueryPolicy(staleAfter: 60, expiresAfter: 600, retry: retry), fetch: source.fetch)
    }
}

private struct NonRetryableError: Error {}

private actor AttemptCounter {
    private(set) var count = 0

    func increment() {
        count += 1
    }
}
