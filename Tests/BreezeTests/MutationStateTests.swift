import Breeze
import Foundation
import Testing

@MainActor
struct MutationStateTests {
    private let clock = TestClock()
    private let source = TestSource(value: "server")
    private let directory = FileManager.default.temporaryDirectory
        .appendingPathComponent("mutation-state-\(UUID().uuidString)", isDirectory: true)

    @Test(arguments: [false, true])
    func tracksAKeyedMutationWhilePendingAndDropsItOnSettlementByDefault(fails: Bool) async throws {
        let store = makeStore()
        let key = MutationKey("api/items", parameters: ["id": "1"])
        let recorder = StateRecorder(store.observeMutations(.exact(key)))
        #expect(await eventually { recorder.states.count == 1 && recorder.states.last?.isEmpty == true })
        let gate = Gate()

        let task = Task {
            try await store.mutate(Mutation(key: key, payload: "draft") {
                await gate.wait()
                if fails { throw TestError() }
                return "saved"
            })
        }

        #expect(await eventually { recorder.states.last?.count == 1 })
        let pending = try #require(recorder.states.last?.first)
        #expect(pending.key == key)
        #expect(pending.isPending)
        #expect(!pending.isSucceeded)
        #expect(!pending.isFailed)
        #expect(pending.error == nil)
        #expect(pending.settledAt == nil)
        #expect(pending.submittedAt == clock.now)
        #expect(pending.payload(as: String.self) == "draft")
        #expect(pending.result(as: String.self) == nil)
        #expect(store.mutations(matching: .exact(key)).map(\.id) == [pending.id])

        gate.open()
        _ = try? await task.value

        #expect(await eventually { recorder.states.last?.isEmpty == true })
        #expect(store.mutations(matching: .exact(key)).isEmpty)
        recorder.stop()
    }

    @Test
    func doesNotRecordUnkeyedMutationsAndIsolatesUnrelatedFilters() async throws {
        let store = makeStore()
        let watchedKey = MutationKey("api/items", parameters: ["id": "1"])
        let otherKey = MutationKey("api/other", parameters: ["id": "2"])
        let recorder = StateRecorder(store.observeMutations(.exact(watchedKey)))
        #expect(await eventually { recorder.states.count == 1 })

        try await store.mutate(Mutation { "unkeyed" })
        try await store.mutate(Mutation(key: otherKey, payload: "other", retention: .latestSucceededPerKey) { "done" })

        #expect(await eventually(timeout: 0.15) { recorder.states.count > 1 } == false)
        #expect(store.mutations(matching: .exact(watchedKey)).isEmpty)
        #expect(store.mutations(matching: .exact(otherKey)).count == 1)
        #expect(store.mutations(matching: .all).count == 1)
        recorder.stop()
    }

    @Test
    func preservesSubmissionOrderAcrossConcurrentMatchingMutations() async throws {
        let store = makeStore()
        let firstGate = Gate()
        let secondGate = Gate()

        let first = Task {
            try await store.mutate(Mutation(key: MutationKey("api/items", parameters: ["id": "1"]), payload: "a") {
                await firstGate.wait()
            })
        }
        #expect(await eventually { firstGate.isWaiting })
        let second = Task {
            try await store.mutate(Mutation(key: MutationKey("api/items", parameters: ["id": "2"]), payload: "b") {
                await secondGate.wait()
            })
        }
        #expect(await eventually { secondGate.isWaiting })

        let records = store.mutations(matching: MutationFilter("api/items"))
        #expect(records.compactMap { $0.payload(as: String.self) } == ["a", "b"])

        firstGate.open()
        secondGate.open()
        try await first.value
        try await second.value
    }

    @Test
    func retainsSucceededAndFailedMutationsForTheConfiguredSettlementDuration() async throws {
        let store = makeStore()
        let succeededKey = MutationKey("api/items", parameters: ["id": "1"])
        let failedKey = MutationKey("api/items", parameters: ["id": "2"])
        let recorder = StateRecorder(store.observeMutations(MutationFilter("api/items")))
        #expect(await eventually { recorder.states.count == 1 })

        _ = try await store.mutate(Mutation(key: succeededKey, payload: "in-1", retention: .afterSettlement(0.1)) {
            "out-1"
        })
        await #expect(throws: TestError.self) {
            try await store.mutate(Mutation(key: failedKey, payload: "in-2", retention: .afterSettlement(0.1)) {
                throw TestError()
            })
        }

        let retained = store.mutations(matching: MutationFilter("api/items"))
        #expect(retained.count == 2)
        #expect(retained[0].isSucceeded)
        #expect(retained[0].payload(as: String.self) == "in-1")
        #expect(retained[0].result(as: String.self) == "out-1")
        #expect(retained[0].settledAt == clock.now)
        #expect(retained[1].isFailed)
        #expect(retained[1].error is TestError)
        #expect(retained[1].payload(as: String.self) == "in-2")
        #expect(retained[1].result(as: String.self) == nil)

        clock.advance(by: 0.2)
        #expect(await eventually { recorder.states.last?.isEmpty == true })
        #expect(store.mutations(matching: MutationFilter("api/items")).isEmpty)
        recorder.stop()
    }

    @Test
    func dropsSettledMutationImmediatelyWhenAfterSettlementDurationIsNonPositiveAndKeepsInfinity() async throws {
        let store = makeStore()
        let zeroKey = MutationKey("api/items", parameters: ["id": "zero"])
        let infiniteKey = MutationKey("api/items", parameters: ["id": "inf"])

        try await store.mutate(Mutation(key: zeroKey, payload: "z", retention: .afterSettlement(0)) {})
        try await store.mutate(Mutation(key: infiniteKey, payload: "i", retention: .afterSettlement(.infinity)) {})

        clock.advance(by: 100_000)
        #expect(store.mutations(matching: .exact(zeroKey)).isEmpty)
        #expect(store.mutations(matching: .exact(infiniteKey)).count == 1)
    }

    @Test
    func latestSucceededPerKeyReplacesPreviousSuccessAndPreservesItWhenALaterAttemptFails() async throws {
        let store = makeStore()
        let keyA = MutationKey("api/flags", parameters: ["id": "a"])
        let keyB = MutationKey("api/flags", parameters: ["id": "b"])

        try await store.mutate(Mutation(key: keyA, payload: true, retention: .latestSucceededPerKey, scope: .inOrder("flag/a")) {})
        try await store.mutate(Mutation(key: keyB, payload: true, retention: .latestSucceededPerKey, scope: .inOrder("flag/b")) {})

        let failingGate = Gate()
        let failed = Task {
            try await store.mutate(Mutation(key: keyA, payload: false, retention: .latestSucceededPerKey, scope: .inOrder("flag/a")) {
                await failingGate.wait()
                throw TestError()
            })
        }
        #expect(await eventually { failingGate.isWaiting })

        let whilePending = store.mutations(matching: .exact(keyA))
        #expect(whilePending.count == 2)
        #expect(whilePending[0].isSucceeded && whilePending[0].payload(as: Bool.self) == true)
        #expect(whilePending[1].isPending && whilePending[1].payload(as: Bool.self) == false)

        failingGate.open()
        await #expect(throws: TestError.self) { try await failed.value }

        let afterFailure = store.mutations(matching: .exact(keyA))
        #expect(afterFailure.count == 1)
        #expect(afterFailure[0].isSucceeded && afterFailure[0].payload(as: Bool.self) == true)

        try await store.mutate(Mutation(key: keyA, payload: false, retention: .latestSucceededPerKey, scope: .inOrder("flag/a")) {})

        let afterSecondSuccess = store.mutations(matching: .exact(keyA))
        #expect(afterSecondSuccess.count == 1)
        #expect(afterSecondSuccess[0].isSucceeded && afterSecondSuccess[0].payload(as: Bool.self) == false)
        #expect(store.mutations(matching: .exact(keyB)).first?.payload(as: Bool.self) == true)
    }

    @Test
    func removesWaitingMutationsReplacedByLatestWinsOrCancelledWhenStoreIsNotCurrent() async throws {
        let session = Session()
        let store = makeStore(isCurrent: { session.isCurrent })
        let key = MutationKey("api/flags", parameters: ["id": "a"])

        try await store.mutate(Mutation(key: key, payload: "confirmed", retention: .latestSucceededPerKey) {})

        let gate = Gate()
        let running = Task {
            try await store.mutate(Mutation(key: key, payload: "running", retention: .whilePending, scope: .latestWins("a")) {
                await gate.wait()
            })
        }
        #expect(await eventually { gate.isWaiting })

        let replaced = Task {
            try await store.mutate(Mutation(key: key, payload: "replaced", retention: .afterSettlement(60), scope: .latestWins("a")) {})
        }
        #expect(await eventually { store.mutations(matching: .exact(key)).compactMap { $0.payload(as: String.self) } == ["confirmed", "running", "replaced"] })

        let latest = Task {
            try await store.mutate(Mutation(key: key, payload: "latest", retention: .latestSucceededPerKey, scope: .latestWins("a")) {})
        }
        await #expect(throws: CancellationError.self) { try await replaced.value }
        #expect(store.mutations(matching: .exact(key)).compactMap { $0.payload(as: String.self) } == ["confirmed", "running", "latest"])

        session.isCurrent = false
        gate.open()

        try await running.value
        await #expect(throws: CancellationError.self) { try await latest.value }
        #expect(store.mutations(matching: .exact(key)).compactMap { $0.payload(as: String.self) } == ["confirmed"])
    }

    @Test
    func supersedesConfirmedMutationOnlyAfterANewerFetchOrSetDataLands() async throws {
        let store = makeStore()
        let key = MutationKey("api/flags", parameters: ["id": "a"])

        source.isHeld = true
        let earlierFetch = Task { try await store.refetch(query()) }
        #expect(await eventually { source.fetchCount == 1 })

        try await store.mutate(Mutation(key: key, payload: true, retention: .latestSucceededPerKey) {})
        let confirmed = try #require(store.mutations(matching: .exact(key)).first)

        source.release()
        _ = try await earlierFetch.value

        let recorder = StateRecorder(store.observe(query(), mutations: .exact(key)))
        #expect(await eventually { recorder.states.last?.0.data == "server" })
        let stateFromEarlierFetch = try #require(recorder.states.last?.0)
        #expect(!stateFromEarlierFetch.supersedes(confirmed))

        source.value = "fresh"
        _ = try await store.refetch(query())
        #expect(await eventually { recorder.states.last?.0.data == "fresh" })
        let stateFromLaterFetch = try #require(recorder.states.last?.0)
        #expect(stateFromLaterFetch.supersedes(confirmed))

        try await store.mutate(Mutation(key: key, payload: false, retention: .latestSucceededPerKey) {
            await store.setData("from-perform", for: self.query())
        })
        let secondConfirmed = try #require(store.mutations(matching: .exact(key)).first)
        #expect(await eventually { recorder.states.last?.0.data == "from-perform" })
        #expect(!recorder.states.last!.0.supersedes(secondConfirmed))

        store.setData("external-sync", for: query())
        #expect(await eventually { recorder.states.last?.0.data == "external-sync" })
        #expect(recorder.states.last!.0.supersedes(secondConfirmed))
        recorder.stop()
    }

    @Test
    func diskRestoredDataDoesNotSupersedeAMutationConfirmedInTheCurrentStore() async throws {
        let first = makeStore()
        _ = try await first.refetch(query(persistence: .json))
        first.close()
        await first.waitForPendingWrites()

        let store = makeStore()
        let key = MutationKey("api/flags", parameters: ["id": "a"])
        try await store.mutate(Mutation(key: key, payload: true, retention: .latestSucceededPerKey) {})
        let confirmed = try #require(store.mutations(matching: .exact(key)).first)

        let recorder = StateRecorder(store.observe(query(persistence: .json), mutations: .exact(key)))
        #expect(await eventually { recorder.states.first?.0.data == "server" })
        let restored = try #require(recorder.states.first)
        #expect(!restored.0.supersedes(confirmed))
        #expect(restored.1.map(\.id) == [confirmed.id])
        recorder.stop()
    }

    @Test
    func combinedObserverCommunicatesConfirmedOfflineWriteWithoutPoisoningCollectionQuery() async throws {
        let store = makeStore()
        source.error = TestError()
        let userA = MutationKey("api/flags", parameters: ["id": "a"])
        let userB = MutationKey("api/flags", parameters: ["id": "b"])

        let observerA = StateRecorder(store.observe(query(), mutations: .exact(userA)))
        #expect(await eventually { observerA.states.last?.0.error is TestError && observerA.states.last?.0.isFetching == false })

        try await store.mutate(Mutation(
            key: userA,
            payload: true,
            retention: .latestSucceededPerKey,
            invalidates: [.exact(query().key)]
        ) {})

        #expect(await eventually {
            guard let last = observerA.states.last else { return false }
            return last.0.data == nil && last.1.first?.isSucceeded == true && last.1.first?.payload(as: Bool.self) == true
        })

        #expect(store.data(for: query()) == nil)
        await #expect(throws: TestError.self) {
            try await store.fetch(query(), ifStale: .refetchInBackground)
        }

        let lateObserverA = StateRecorder(store.observe(query(), mutations: .exact(userA)))
        let observerB = StateRecorder(store.observe(query(), mutations: .exact(userB)))
        #expect(await eventually { !lateObserverA.states.isEmpty && !observerB.states.isEmpty })
        #expect(lateObserverA.states.first?.1.first?.payload(as: Bool.self) == true)
        #expect(lateObserverA.states.first?.0.supersedes(lateObserverA.states.first!.1[0]) == false)
        #expect(observerB.states.first?.0.data == nil)
        #expect(observerB.states.first?.1.isEmpty == true)

        source.error = nil
        source.value = "a-confirmed"
        _ = try await store.refetch(query())

        #expect(await eventually {
            guard let last = observerA.states.last, let record = last.1.first else { return false }
            return last.0.data == "a-confirmed" && last.0.supersedes(record)
        })

        observerA.stop()
        lateObserverA.stop()
        observerB.stop()
    }

    @Test
    func combinedObserverEmitsAtomicallyWithoutDuplicatesWhenMutationUpdatesQueryAndMutationState() async throws {
        let store = makeStore()
        let key = MutationKey("api/items", parameters: ["id": "1"])
        _ = try await store.refetch(query())
        let recorder = StateRecorder(store.observe(query(), mutations: .exact(key)))
        #expect(await eventually { recorder.states.count == 1 })
        let gate = Gate()

        let task = Task {
            try await store.mutate(Mutation(
                key: key,
                payload: "!",
                retention: .latestSucceededPerKey,
                optimisticUpdates: [QueryUpdate(.exact(query().key), as: String.self) { $0 + "!" }]
            ) {
                await gate.wait()
                return "ok"
            })
        }

        #expect(await eventually { gate.isWaiting && recorder.states.count == 2 })
        #expect(recorder.states[1].0.data == "server!")
        #expect(recorder.states[1].1.count == 1)
        #expect(recorder.states[1].1[0].isPending)

        gate.open()
        _ = try await task.value

        #expect(await eventually { recorder.states.count == 3 })
        #expect(await eventually(timeout: 0.15) { recorder.states.count > 3 } == false)
        #expect(recorder.states[2].0.data == "server!")
        #expect(recorder.states[2].1.count == 1)
        #expect(recorder.states[2].1[0].isSucceeded)
        recorder.stop()
    }

    @Test
    func refetchTriggerRecoverySupersedesConfirmedOfflineMutation() async throws {
        let (triggerStream, triggerContinuation) = AsyncStream<Void>.makeStream()
        let trigger = RefetchTrigger(events: { triggerStream })
        let store = QueryStore(
            directory: directory,
            now: { [clock] in clock.now },
            isRetryable: { _ in false },
            refetchTriggers: [trigger]
        )
        source.error = TestError()
        let key = MutationKey("api/flags", parameters: ["id": "a"])

        let recorder = StateRecorder(store.observe(query(), mutations: .exact(key)))
        #expect(await eventually { recorder.states.last?.0.error is TestError && recorder.states.last?.0.isFetching == false })

        try await store.mutate(Mutation(
            key: key,
            payload: true,
            retention: .latestSucceededPerKey,
            invalidates: [.exact(query().key)]
        ) {})

        #expect(await eventually {
            guard let last = recorder.states.last, let record = last.1.first else { return false }
            return last.0.data == nil && !last.0.isFetching && record.isSucceeded && !last.0.supersedes(record)
        })

        source.error = nil
        source.value = "recovered"
        triggerContinuation.yield()

        #expect(await eventually {
            guard let last = recorder.states.last, let record = last.1.first else { return false }
            return last.0.data == "recovered" && last.0.supersedes(record)
        })

        triggerContinuation.finish()
        recorder.stop()
    }

    @Test
    func closingStoreClearsRetainedMutationsAndFinishesObservers() async throws {
        let store = makeStore()
        let key = MutationKey("api/flags", parameters: ["id": "a"])
        try await store.mutate(Mutation(key: key, payload: true, retention: .latestSucceededPerKey) {})
        let gate = Gate()
        let inFlight = Task {
            try await store.mutate(Mutation(key: MutationKey("api/flags", parameters: ["id": "b"]), payload: true, retention: .latestSucceededPerKey) {
                await gate.wait()
            })
        }
        #expect(await eventually { gate.isWaiting })

        let mutationRecorder = StateRecorder(store.observeMutations(MutationFilter("api/flags")))
        let combinedRecorder = StateRecorder(store.observe(query(), mutations: MutationFilter("api/flags")))
        #expect(await eventually { mutationRecorder.states.last?.count == 2 && !combinedRecorder.states.isEmpty })

        store.close()
        gate.open()
        try await inFlight.value

        #expect(await eventually { mutationRecorder.isFinished && combinedRecorder.isFinished })
        #expect(store.mutations(matching: .all).isEmpty)

        let closedMutations = StateRecorder(store.observeMutations(.all))
        let closedCombined = StateRecorder(store.observe(query(), mutations: .all))
        #expect(await eventually { closedMutations.isFinished && closedCombined.isFinished })
    }

    private func makeStore(isCurrent: @escaping () -> Bool = { true }) -> QueryStore {
        QueryStore(directory: directory, now: { [clock] in clock.now }, isRetryable: { _ in false }, refetchTriggers: [], isCurrent: isCurrent)
    }

    private func query(persistence: QueryPersistence<String>? = nil) -> Query<String> {
        Query(
            key: QueryKey("api/items"),
            policy: QueryPolicy(staleAfter: 60, expiresAfter: 600),
            persistence: persistence,
            fetch: source.fetch
        )
    }
}

@MainActor
private final class Session {
    var isCurrent = true
}
