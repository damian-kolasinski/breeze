import Breeze
import Foundation
import Testing

@MainActor
struct MutationScopeTests {
    private let clock = TestClock()
    private let source = TestSource(value: "first")
    private let performed = Performed()
    private let directory = FileManager.default.temporaryDirectory
        .appendingPathComponent("mutation-scope-\(UUID().uuidString)", isDirectory: true)

    @Test
    func runsTheMutationsOfAnInOrderScopeOneAtATimeInTheOrderTheyWereSubmitted() async throws {
        let store = makeStore()
        let recorder = await observeLoaded(store)
        let first = Gate()
        let second = Gate()
        let a = Task { try await store.mutate(appending("a", scope: .inOrder("items"), gate: first)) }
        #expect(await eventually { first.isWaiting })
        let b = Task { try await store.mutate(appending("b", scope: .inOrder("items"), gate: second)) }
        #expect(await eventually { recorder.states.last?.data == "firstab" })
        let c = Task { try await store.mutate(appending("c", scope: .inOrder("items"))) }
        #expect(await eventually { recorder.states.last?.data == "firstabc" })
        #expect(await eventually(timeout: 0.2) { performed.suffixes.count > 1 } == false)

        first.open()

        #expect(try await a.value == "a")
        #expect(await eventually { second.isWaiting })
        #expect(performed.suffixes == ["a", "b"])
        second.open()
        #expect(try await b.value == "b")
        #expect(try await c.value == "c")
        #expect(performed.suffixes == ["a", "b", "c"])
        #expect(recorder.states.last?.data == "firstabc")
        recorder.stop()
    }

    @Test
    func replacesTheMutationsWaitingInALatestWinsScopeAndSendsOnlyTheLast() async throws {
        let store = makeStore()
        let recorder = await observeLoaded(store)
        let gate = Gate()
        let running = Task { try await store.mutate(appending("a", scope: .latestWins("items"), gate: gate)) }
        #expect(await eventually { gate.isWaiting })
        let replaced = Task { try await store.mutate(appending("b", scope: .latestWins("items"))) }
        #expect(await eventually { recorder.states.last?.data == "firstab" })

        let latest = Task { try await store.mutate(appending("c", scope: .latestWins("items"))) }

        await #expect(throws: CancellationError.self) { try await replaced.value }
        #expect(await eventually { recorder.states.last?.data == "firstac" })
        #expect(!recorder.states.contains { $0.data == "firstabc" })
        gate.open()
        #expect(try await running.value == "a")
        #expect(try await latest.value == "c")
        #expect(performed.suffixes == ["a", "c"])
        #expect(recorder.states.last?.data == "firstac")
        recorder.stop()
    }

    @Test
    func rollsBackAFailedMutationAndKeepsTheUpdatesOfTheOnesWaitingBehindIt() async throws {
        let store = makeStore()
        let recorder = await observeLoaded(store)
        let failing = Gate()
        let waiting = Gate()
        let failed = Task { try await store.mutate(appending("a", scope: .inOrder("items"), gate: failing, fails: true)) }
        #expect(await eventually { failing.isWaiting })
        let next = Task { try await store.mutate(appending("b", scope: .inOrder("items"), gate: waiting)) }
        #expect(await eventually { recorder.states.last?.data == "firstab" })
        let last = Task { try await store.mutate(appending("c", scope: .inOrder("items"))) }
        #expect(await eventually { recorder.states.last?.data == "firstabc" })
        source.value = "second"
        try await store.refetch(query())
        #expect(await eventually { recorder.states.last?.data == "secondabc" })

        failing.open()

        await #expect(throws: TestError.self) { try await failed.value }
        #expect(await eventually { recorder.states.last?.data == "secondbc" })
        #expect(await eventually { waiting.isWaiting })
        waiting.open()
        #expect(try await next.value == "b")
        #expect(try await last.value == "c")
        #expect(performed.suffixes == ["a", "b", "c"])
        #expect(recorder.states.last?.data == "secondbc")
        recorder.stop()
    }

    @Test
    func cancelsTheMutationsWaitingInAScopeWhenTheStoreClosesAndLetsTheRunningOneFinish() async throws {
        let store = makeStore()
        let recorder = await observeLoaded(store)
        let gate = Gate()
        let running = Task { try await store.mutate(appending("a", scope: .inOrder("items"), gate: gate)) }
        #expect(await eventually { gate.isWaiting })
        let waiting = Task { try await store.mutate(appending("b", scope: .inOrder("items"))) }
        #expect(await eventually { recorder.states.last?.data == "firstab" })

        store.close()

        await store.waitForPendingWrites()

        await #expect(throws: CancellationError.self) { try await waiting.value }
        await #expect(throws: CancellationError.self) {
            try await store.mutate(appending("c", scope: .inOrder("items")))
        }
        gate.open()
        #expect(try await running.value == "a")
        #expect(performed.suffixes == ["a"])
        #expect(await eventually { recorder.isFinished })
    }

    @Test
    func doesNotRunAWaitingMutationOnceItsStoreStopsBeingCurrent() async throws {
        let session = Session()
        let store = makeStore(isCurrent: { session.isCurrent })
        let recorder = await observeLoaded(store)
        let gate = Gate()
        let running = Task { try await store.mutate(appending("a", scope: .inOrder("items"), gate: gate)) }
        #expect(await eventually { gate.isWaiting })
        let first = Task { try await store.mutate(appending("b", scope: .inOrder("items"))) }
        #expect(await eventually { recorder.states.last?.data == "firstab" })
        let second = Task { try await store.mutate(appending("c", scope: .inOrder("items"))) }
        #expect(await eventually { recorder.states.last?.data == "firstabc" })

        session.isCurrent = false
        gate.open()

        #expect(try await running.value == "a")
        await #expect(throws: CancellationError.self) { try await first.value }
        await #expect(throws: CancellationError.self) { try await second.value }
        #expect(performed.suffixes == ["a"])
        #expect(await eventually { recorder.states.last?.data == "firsta" })
        recorder.stop()
    }

    @Test
    func waitsForTheRefetchesOfAScopedMutationWithoutHoldingBackTheNextOne() async throws {
        let store = makeStore()
        let recorder = await observeLoaded(store)
        source.isHeld = true
        source.value = "second"
        let returns = Performed()

        let first = Task {
            let result = try await store.mutate(invalidating("a"))
            await returns.append(result)
        }
        #expect(await eventually { source.fetchCount == 2 })
        let second = Task {
            let result = try await store.mutate(invalidating("b"))
            await returns.append(result)
        }
        #expect(await eventually { performed.suffixes == ["a", "b"] && source.fetchCount == 3 })
        #expect(await eventually(timeout: 0.2) { !returns.suffixes.isEmpty } == false)

        source.release()

        try await first.value
        try await second.value
        #expect(Set(returns.suffixes) == ["a", "b"])
        #expect(source.finishedCount == 3)
        #expect(recorder.states.last?.data == "second")
        recorder.stop()
    }

    private func makeStore(isCurrent: @escaping () -> Bool = { true }) -> QueryStore {
        QueryStore(directory: directory, now: { [clock] in clock.now }, isRetryable: { _ in false }, refetchTriggers: [], isCurrent: isCurrent)
    }

    private func query() -> Query<String> {
        Query(
            key: QueryKey("api/items", parameters: ["days": "7"]),
            policy: QueryPolicy(staleAfter: 60, expiresAfter: 600),
            fetch: source.fetch
        )
    }

    private func invalidating(_ suffix: String) -> Mutation<String> {
        Mutation(invalidates: [QueryFilter("api/items")], waitsForRefetches: true, scope: .inOrder("items")) { [performed] in
            await performed.append(suffix)
            return suffix
        }
    }

    private func appending(_ suffix: String, scope: MutationScope, gate: Gate? = nil, fails: Bool = false) -> Mutation<String> {
        Mutation(
            optimisticUpdates: [QueryUpdate(QueryFilter("api/items"), as: String.self) { $0 + suffix }],
            scope: scope
        ) { [performed] in
            await performed.append(suffix)
            await gate?.wait()
            if fails { throw TestError() }
            return suffix
        }
    }

    private func observeLoaded(_ store: QueryStore) async -> StateRecorder<QueryState<String>> {
        let recorder = StateRecorder(store.observe(query()))
        #expect(await eventually { recorder.states.last?.data != nil && recorder.states.last?.isFetching == false })
        return recorder
    }
}

@MainActor
private final class Session {
    var isCurrent = true
}

@MainActor
private final class Performed {
    private(set) var suffixes: [String] = []

    func append(_ suffix: String) {
        suffixes.append(suffix)
    }
}
