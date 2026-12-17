import Foundation

@MainActor
public final class QueryStore: QueryCache {
    private struct Entry {
        var data: (any Sendable)?
        var dataUpdatedAt: Date?
        var dataRevision: Int?
        var error: (any Error)?
        var staleAfter: TimeInterval
        var expiresAfter: TimeInterval
        var generation = 0
        var revision = 0
        var isFetching = false
        var isInvalidated = false
        var persistedAt: Date?
        var isPersistedAsInvalidated = false
        var fetchTask: Task<FetchOutcome, Never>?
        var encode: (@Sendable (any Sendable) throws -> Data)?
        var storage = QueryStorage.cache
        var fetchAgain: ((QueryStore) -> Void)?

        init(policy: QueryPolicy) {
            staleAfter = policy.staleAfter
            expiresAfter = policy.expiresAfter
        }
    }

    private enum FetchOutcome: Sendable {
        case succeeded((any Sendable)?)
        case failed(any Error)
        case superseded
    }

    private struct Observer {
        let refetchesOnTriggers: Bool
        let emit: (QuerySnapshot) -> Void
        let finish: () -> Void
    }

    private struct OptimisticLayer {
        let id: UUID
        let updates: [QueryUpdate]
        var revision: Int
    }

    private struct WaitingMutation {
        let id: UUID
        let turn: CheckedContinuation<Bool, Never>
    }

    private struct TrackedMutation {
        let id: UUID
        let key: MutationKey
        let payload: (any Sendable)?
        let retention: MutationRetention
        let submittedAt: Date
        var status: MutationStatus
        var settledAt: Date?
        var settledRevision: Int?
        var result: (any Sendable)?
        var expiresAt: Date?

        var record: MutationRecord {
            MutationRecord(
                id: id,
                key: key,
                status: status,
                submittedAt: submittedAt,
                settledAt: settledAt,
                settledRevision: settledRevision,
                payload: payload,
                result: result
            )
        }
    }

    private struct MutationObserver {
        let filter: MutationFilter
        let emit: ([MutationRecord]) -> Void
        let finish: () -> Void
    }

    private var entries: [QueryKey: Entry] = [:]
    private var observers: [QueryKey: [UUID: Observer]] = [:]
    private var deadlines: [QueryKey: Task<Void, Never>] = [:]
    private var optimisticLayers: [OptimisticLayer] = []
    private var trackedMutations: [TrackedMutation] = []
    private var mutationObservers: [UUID: MutationObserver] = [:]
    private var mutationDeadlines: [UUID: Task<Void, Never>] = [:]
    private var waitingMutations: [String: [WaitingMutation]] = [:]
    private var invalidations: [QueryFilter: Date] = [:]
    private var longestExpiry: TimeInterval = 0
    private var pendingWrites: Task<Void, Never>?
    private var lastGeneration = 0
    private var lastRevision = 0
    private var notificationEpoch = 0
    private var isClosed = false
    private var triggerListeners: [Task<Void, Never>] = []
    private let cacheDisk: QueryDiskStorage
    private let durableDisk: QueryDiskStorage
    private let now: @Sendable () -> Date
    private let sleep: @Sendable (TimeInterval) async throws -> Void
    private let isRetryable: @Sendable (any Error) -> Bool
    private let refetchTriggers: [RefetchTrigger]
    private let isCurrent: () -> Bool

    public init(
        directory: URL,
        durableDirectory: URL? = nil,
        now: @escaping @Sendable () -> Date = Date.init,
        sleep: @escaping @Sendable (TimeInterval) async throws -> Void = { try await Task.sleep(nanoseconds: UInt64($0 * 1_000_000_000)) },
        isRetryable: @escaping @Sendable (any Error) -> Bool = QueryRetry.isRetryable,
        refetchTriggers: [RefetchTrigger] = RefetchTrigger.platformDefaults,
        isCurrent: @escaping () -> Bool = { true }
    ) {
        let cacheDisk = QueryDiskStorage(directory: directory, now: now)
        let durableDisk = durableDirectory.map { QueryDiskStorage(directory: $0, now: now) } ?? cacheDisk
        self.cacheDisk = cacheDisk
        self.durableDisk = durableDisk
        self.now = now
        self.sleep = sleep
        self.isRetryable = isRetryable
        self.refetchTriggers = refetchTriggers
        self.isCurrent = isCurrent
        let disks = durableDisk === cacheDisk ? [cacheDisk] : [cacheDisk, durableDisk]
        pendingWrites = Task {
            for disk in disks {
                await disk.removeExpiredRecordsAndIndexTheRest()
            }
        }
    }

    deinit {
        triggerListeners.forEach { $0.cancel() }
        mutationDeadlines.values.forEach { $0.cancel() }
    }

    public func observe<Value>(_ query: Query<Value>, refetchesOnTriggers: Bool) -> AsyncStream<QueryState<Value>> {
        let (stream, continuation) = AsyncStream.makeStream(of: QueryState<Value>.self)
        let id = UUID()
        let key = query.key
        let policy = query.policy
        continuation.onTermination = { [weak self] _ in
            Task { @MainActor in self?.unsubscribe(id, from: key) }
        }
        subscribe(id, to: query, observer: Observer(
            refetchesOnTriggers: refetchesOnTriggers,
            emit: { [now] snapshot in continuation.yield(QueryState(snapshot, policy: policy, now: now())) },
            finish: { continuation.finish() }
        ))
        return stream
    }

    public func observe<Value>(
        _ query: Query<Value>,
        mutations filter: MutationFilter,
        refetchesOnTriggers: Bool
    ) -> AsyncStream<(QueryState<Value>, [MutationRecord])> {
        let (stream, continuation) = AsyncStream.makeStream(of: (QueryState<Value>, [MutationRecord]).self)
        guard !isClosed else {
            continuation.finish()
            return stream
        }
        let queryObserverID = UUID()
        let mutationObserverID = UUID()
        let key = query.key
        let policy = query.policy
        var lastEmittedEpoch: Int?
        discardExpiredMutations()
        continuation.onTermination = { [weak self] _ in
            Task { @MainActor in
                self?.unsubscribe(queryObserverID, from: key)
                self?.unsubscribeMutations(mutationObserverID)
            }
        }
        mutationObservers[mutationObserverID] = MutationObserver(
            filter: filter,
            emit: { [weak self, now] records in
                guard let self, lastEmittedEpoch != self.notificationEpoch,
                      let snapshot = self.snapshot(of: key) else { return }
                lastEmittedEpoch = self.notificationEpoch
                continuation.yield((QueryState(snapshot, policy: policy, now: now()), records))
            },
            finish: {}
        )
        subscribe(queryObserverID, to: query, observer: Observer(
            refetchesOnTriggers: refetchesOnTriggers,
            emit: { [weak self, now] snapshot in
                guard let self else { return }
                lastEmittedEpoch = self.notificationEpoch
                continuation.yield((QueryState(snapshot, policy: policy, now: now()), self.currentMutations(matching: filter)))
            },
            finish: { continuation.finish() }
        ))
        return stream
    }

    public func observeMutations(_ filter: MutationFilter) -> AsyncStream<[MutationRecord]> {
        let (stream, continuation) = AsyncStream.makeStream(of: [MutationRecord].self)
        guard !isClosed else {
            continuation.finish()
            return stream
        }
        let id = UUID()
        discardExpiredMutations()
        continuation.onTermination = { [weak self] _ in
            Task { @MainActor in self?.unsubscribeMutations(id) }
        }
        mutationObservers[id] = MutationObserver(
            filter: filter,
            emit: { continuation.yield($0) },
            finish: { continuation.finish() }
        )
        continuation.yield(currentMutations(matching: filter))
        return stream
    }

    public func mutations(matching filter: MutationFilter) -> [MutationRecord] {
        guard !isClosed else { return [] }
        discardExpiredMutations()
        return currentMutations(matching: filter)
    }

    @discardableResult
    public func refetch<Value>(_ query: Query<Value>) async throws -> Value {
        guard !isClosed else { return try await Self.run(query.fetch) }
        return try await settledData(of: query.key, following: startFetch(query))
    }

    public func fetch<Value>(_ query: Query<Value>, ifStale: StaleRead) async throws -> Value {
        guard !isClosed else { return try await Self.run(query.fetch) }
        let key = query.key
        longestExpiry = max(longestExpiry, query.policy.expiresAfter)
        restorePersistedData(for: query)
        discardExpiredData(for: key)
        entries[key]?.encode = query.encode
        entries[key]?.storage = query.storage
        if let entry = entries[key], let cached = snapshot(of: key)?.data as? Value {
            let isStale = needsFetch(entry, policy: query.policy)
            if !isStale || ifStale == .refetchInBackground {
                if isStale, !entry.isFetching {
                    startFetch(query)
                }
                scheduleDeadline(for: key)
                return cached
            }
        }
        let running = entries[key].flatMap { $0.isFetching ? $0.fetchTask : nil }
        let fetched: Value = try await settledData(of: key, following: running ?? startFetch(query))
        return snapshot(of: key)?.data as? Value ?? fetched
    }

    public func data<Value>(for query: Query<Value>) -> Value? {
        guard !isClosed else { return nil }
        longestExpiry = max(longestExpiry, query.policy.expiresAfter)
        restorePersistedData(for: query)
        discardExpiredData(for: query.key)
        return snapshot(of: query.key)?.data as? Value
    }

    public func setData<Value>(_ value: Value, for query: Query<Value>) {
        guard !isClosed, !Task.isCancelled else { return }
        store(value, for: query)
    }

    public func setData<Value>(for query: Query<Value>, update: (Value?) -> Value?) {
        guard !isClosed, !Task.isCancelled else { return }
        let key = query.key
        longestExpiry = max(longestExpiry, query.policy.expiresAfter)
        restorePersistedData(for: query)
        discardExpiredData(for: key)
        guard let value = update(entries[key]?.data as? Value) else {
            scheduleDeadline(for: key)
            return
        }
        store(value, for: query)
    }

    @discardableResult
    public func mutate<Result>(_ mutation: Mutation<Result>) async throws -> Result {
        guard !isClosed else {
            guard mutation.scope == nil else { throw CancellationError() }
            return try await Self.run(mutation.perform)
        }
        let id = UUID()
        notificationEpoch += 1
        let replaced = mutation.scope.map { replaceWaitingMutations(in: $0) } ?? (updates: [], mutationKeys: [])
        optimisticLayers.append(OptimisticLayer(id: id, updates: mutation.optimisticUpdates, revision: lastRevision))
        if let key = mutation.key {
            trackedMutations.append(TrackedMutation(
                id: id,
                key: key,
                payload: mutation.payload,
                retention: mutation.retention,
                submittedAt: now(),
                status: .pending
            ))
        }
        notifyEntries(matching: (replaced.updates + mutation.optimisticUpdates).map(\.filter))
        let changedMutationKeys = replaced.mutationKeys + (mutation.key.map { [$0] } ?? [])
        if !changedMutationKeys.isEmpty {
            notifyMutationObservers(for: changedMutationKeys)
        }
        if let scope = mutation.scope {
            guard await takeTurn(id, in: scope) else { throw CancellationError() }
            guard isCurrent(), !isClosed else {
                notificationEpoch += 1
                let removedKey = removeTrackedMutation(id)
                _ = settleMutation(id, commits: false, invalidating: [])
                if !isClosed, let removedKey {
                    notifyMutationObservers(for: [removedKey])
                }
                endTurn(in: scope)
                throw CancellationError()
            }
            if let index = optimisticLayers.firstIndex(where: { $0.id == id }) {
                optimisticLayers[index].revision = lastRevision
            }
        }
        let outcome: Swift.Result<Result, any Error>
        do {
            outcome = .success(try await Self.run(mutation.perform))
        } catch {
            outcome = .failure(error)
        }
        let succeeded = if case .success = outcome { true } else { false }
        let refetches: [QueryKey: Task<FetchOutcome, Never>]
        if !isClosed {
            notificationEpoch += 1
            let settledKey = settleTrackedMutation(id, outcome: outcome)
            refetches = settleMutation(id, commits: succeeded, invalidating: mutation.invalidates)
            if let settledKey {
                notifyMutationObservers(for: [settledKey])
            }
        } else {
            refetches = [:]
        }
        if let scope = mutation.scope {
            endTurn(in: scope)
        }
        await waitFor(refetches, if: mutation.waitsForRefetches)
        return try outcome.get()
    }

    public func invalidate(_ filter: QueryFilter, waitsForRefetches: Bool) async {
        await waitFor(startInvalidation(filter), if: waitsForRefetches)
    }

    public func remove(_ filter: QueryFilter) async {
        guard !isClosed else { return }
        for key in entries.keys where filter.matches(key) {
            entries[key]?.fetchTask?.cancel()
            deadlines.removeValue(forKey: key)?.cancel()
            guard observers[key] != nil, let removed = entries[key] else {
                entries[key] = nil
                continue
            }
            var emptied = Entry(policy: QueryPolicy(staleAfter: removed.staleAfter, expiresAfter: removed.expiresAfter))
            emptied.encode = removed.encode
            emptied.storage = removed.storage
            emptied.fetchAgain = removed.fetchAgain
            entries[key] = emptied
            notify(key)
        }
        enqueueWrite(to: disks) { disk in await disk.remove(matching: filter) }
        let removal = pendingWrites
        await removal?.value
    }

    public func waitForPendingWrites() async {
        await pendingWrites?.value
    }

    public func close() {
        isClosed = true
        let cancelled = waitingMutations.values.flatMap { $0 }
        waitingMutations.removeAll()
        cancelled.forEach { $0.turn.resume(returning: false) }
        entries.values.forEach { $0.fetchTask?.cancel() }
        entries.removeAll()
        optimisticLayers.removeAll()
        trackedMutations.removeAll()
        mutationDeadlines.values.forEach { $0.cancel() }
        mutationDeadlines.removeAll()
        invalidations.removeAll()
        deadlines.values.forEach { $0.cancel() }
        deadlines.removeAll()
        let closedObservers = observers.values.flatMap(\.values)
        observers.removeAll()
        closedObservers.forEach { $0.finish() }
        let closedMutationObservers = Array(mutationObservers.values)
        mutationObservers.removeAll()
        closedMutationObservers.forEach { $0.finish() }
        triggerListeners.forEach { $0.cancel() }
        triggerListeners.removeAll()
    }

    private func store<Value>(_ value: Value, for query: Query<Value>) {
        let key = query.key
        longestExpiry = max(longestExpiry, query.policy.expiresAfter)
        var entry = entries[key] ?? Entry(policy: query.policy)
        lastRevision += 1
        entry.revision = lastRevision
        entry.data = value
        entry.dataUpdatedAt = now()
        entry.dataRevision = lastRevision
        entry.error = nil
        entry.isInvalidated = false
        entry.encode = query.encode
        entry.storage = query.storage
        entries[key] = entry
        persist(key)
        notify(key)
        collectExpiredEntries()
        scheduleDeadline(for: key)
    }

    private func refetchStaleObservedQueries() {
        guard !isClosed else { return }
        for (key, entry) in entries where isRefetchedOnTriggers(key) && !entry.isFetching && needsFetch(entry, staleAfter: entry.staleAfter) {
            entry.fetchAgain?(self)
        }
    }

    private func isRefetchedOnTriggers(_ key: QueryKey) -> Bool {
        observers[key]?.values.contains { $0.refetchesOnTriggers } == true
    }

    private func listenToRefetchTriggersIfNeeded() {
        guard triggerListeners.isEmpty, !isClosed else { return }
        triggerListeners = refetchTriggers.map { trigger in
            let events = trigger.events()
            return Task { [weak self] in
                for await _ in events {
                    self?.refetchStaleObservedQueries()
                }
            }
        }
    }

    private func subscribe<Value>(_ id: UUID, to query: Query<Value>, observer: Observer) {
        guard !isClosed else {
            observer.finish()
            return
        }
        let key = query.key
        longestExpiry = max(longestExpiry, query.policy.expiresAfter)
        observers[key, default: [:]][id] = observer
        listenToRefetchTriggersIfNeeded()
        deadlines.removeValue(forKey: key)?.cancel()
        restorePersistedData(for: query)
        discardExpiredData(for: key)
        entries[key]?.fetchAgain = { store in store.startFetch(query) }
        entries[key]?.encode = query.encode
        entries[key]?.storage = query.storage
        if let entry = entries[key], entry.isFetching || !needsFetch(entry, policy: query.policy) {
            snapshot(of: key).map(observer.emit)
            scheduleDeadline(for: key)
        } else {
            startFetch(query)
        }
    }

    private func unsubscribe(_ id: UUID, from key: QueryKey) {
        observers[key]?[id] = nil
        if observers[key]?.isEmpty == true {
            observers[key] = nil
        }
        collectExpiredEntries()
        scheduleDeadline(for: key)
    }

    private func restorePersistedData<Value>(for query: Query<Value>) {
        let key = query.key
        guard !isClosed, let persistence = query.persistence, entries[key]?.data == nil,
              let restored = disk(for: persistence.storage).readNow(for: key, decode: persistence.decode) else { return }
        var entry = entries[key] ?? Entry(policy: query.policy)
        entry.data = restored.value
        entry.dataUpdatedAt = restored.fetchedAt
        entry.dataRevision = 0
        entry.persistedAt = restored.fetchedAt
        entry.isPersistedAsInvalidated = restored.isInvalidated
        entry.isInvalidated = restored.isInvalidated || invalidations.contains { filter, invalidatedAt in
            filter.matches(key) && restored.fetchedAt <= invalidatedAt
        }
        entries[key] = entry
    }

    private func discardExpiredData(for key: QueryKey) {
        guard var entry = entries[key], isExpired(entry) else { return }
        entry.data = nil
        entry.dataUpdatedAt = nil
        entry.dataRevision = nil
        entries[key] = entry
    }

    private func needsFetch(_ entry: Entry, policy: QueryPolicy) -> Bool {
        needsFetch(entry, staleAfter: policy.staleAfter)
    }

    private func needsFetch(_ entry: Entry, staleAfter: TimeInterval) -> Bool {
        guard entry.data != nil, let dataUpdatedAt = entry.dataUpdatedAt else { return true }
        return entry.isInvalidated || now().timeIntervalSince(dataUpdatedAt) >= staleAfter
    }

    private func isExpired(_ entry: Entry) -> Bool {
        guard let dataUpdatedAt = entry.dataUpdatedAt else { return true }
        return now().timeIntervalSince(dataUpdatedAt) >= entry.expiresAfter
    }

    @discardableResult
    private func startFetch<Value>(_ query: Query<Value>) -> Task<FetchOutcome, Never> {
        let key = query.key
        longestExpiry = max(longestExpiry, query.policy.expiresAfter)
        discardExpiredData(for: key)
        var entry = entries[key] ?? Entry(policy: query.policy)
        entry.fetchTask?.cancel()
        lastGeneration += 1
        let generation = lastGeneration
        let startedRevision = lastRevision
        entry.generation = generation
        entry.isFetching = true
        entry.staleAfter = query.policy.staleAfter
        entry.expiresAfter = query.policy.expiresAfter
        entry.encode = query.encode
        entry.storage = query.storage
        entry.fetchAgain = { store in store.startFetch(query) }
        let retry = query.policy.retry
        let fetchTask = Task { () -> FetchOutcome in
            let result = await attempt(retry, query.fetch)
            guard !isClosed else { return .failed(CancellationError()) }
            guard entries[key]?.generation == generation else { return .superseded }
            switch result {
            case .success(let fetched):
                return .succeeded(complete(query, generation: generation, startedRevision: startedRevision, value: fetched))
            case .failure(let error):
                fail(key, generation: generation, with: error)
                return .failed(error)
            }
        }
        entry.fetchTask = fetchTask
        entries[key] = entry
        notify(key)
        scheduleDeadline(for: key)
        return fetchTask
    }

    @concurrent
    private nonisolated static func run<Output: Sendable>(_ work: @Sendable () async throws -> Output) async throws -> Output {
        try await work()
    }

    private func attempt<Fetched: Sendable>(
        _ retry: QueryRetry,
        _ work: @escaping @Sendable () async throws -> Fetched
    ) async -> Result<Fetched, Error> {
        var failures = 0
        while true {
            do {
                return .success(try await Self.run(work))
            } catch {
                guard failures < retry.retries, !isClosed, !Task.isCancelled, isRetryable(error) else { return .failure(error) }
                do {
                    try await sleep(retry.delay(afterFailure: failures))
                } catch {
                    return .failure(CancellationError())
                }
                failures += 1
            }
        }
    }

    private func settle(_ key: QueryKey, following fetchTask: Task<FetchOutcome, Never>) async throws -> (any Sendable)? {
        var fetchTask = fetchTask
        while true {
            switch await fetchTask.value {
            case .succeeded(let value):
                return value
            case .failed(let error):
                throw error
            case .superseded:
                guard let newer = entries[key]?.fetchTask else { throw CancellationError() }
                fetchTask = newer
            }
        }
    }

    private func settledData<Value>(of key: QueryKey, following fetchTask: Task<FetchOutcome, Never>) async throws -> Value {
        guard let value = try await settle(key, following: fetchTask) as? Value else { throw CancellationError() }
        return value
    }

    private func complete<Value>(_ query: Query<Value>, generation: Int, startedRevision: Int, value: Value) -> Value? {
        let key = query.key
        guard !isClosed, var entry = entries[key], entry.generation == generation else { return nil }
        entry.isFetching = false
        let previous = entry.data as? Value
        let fetchedAt = now()
        entry.data = value
        entry.error = nil
        lastRevision += 1
        entry.revision = lastRevision
        entry.dataUpdatedAt = fetchedAt
        entry.dataRevision = startedRevision
        entry.isInvalidated = false
        let wasPersistedWhileFresh = entry.persistedAt.map { fetchedAt.timeIntervalSince($0) < query.policy.staleAfter } ?? false
        let isPersistedCopyCurrent = previous == value && wasPersistedWhileFresh && entry.isPersistedAsInvalidated == entry.isInvalidated
        let needsWrite = entry.encode != nil && !isPersistedCopyCurrent
        settleFetch(entry, for: key)
        if needsWrite {
            persist(key)
        }
        return value
    }

    private func fail(_ key: QueryKey, generation: Int, with error: Error) {
        guard !isClosed, var entry = entries[key], entry.generation == generation else { return }
        entry.isFetching = false
        entry.error = error
        settleFetch(entry, for: key)
    }

    private func settleFetch(_ entry: Entry, for key: QueryKey) {
        entries[key] = entry
        notify(key)
        collectExpiredEntries()
        scheduleDeadline(for: key)
    }

    private func startInvalidation(_ filter: QueryFilter) -> [QueryKey: Task<FetchOutcome, Never>] {
        guard !isClosed else { return [:] }
        let invalidatedAt = now()
        invalidations = invalidations.filter { invalidatedAt.timeIntervalSince($0.value) < longestExpiry }
        invalidations[filter] = invalidatedAt
        var refetches: [QueryKey: Task<FetchOutcome, Never>] = [:]
        for key in entries.keys where filter.matches(key) {
            entries[key]?.isInvalidated = true
            if entries[key]?.persistedAt != nil {
                entries[key]?.isPersistedAsInvalidated = true
            }
            guard let entry = entries[key] else { continue }
            if observers[key] != nil || entry.isFetching, let fetchAgain = entry.fetchAgain {
                fetchAgain(self)
                refetches[key] = entries[key]?.fetchTask
            } else {
                notify(key)
            }
        }
        enqueueWrite(to: disks) { disk in await disk.markInvalidated(matching: filter, fetchedBy: invalidatedAt) }
        return refetches
    }

    private func waitFor(_ refetches: [QueryKey: Task<FetchOutcome, Never>], if isWaited: Bool) async {
        guard isWaited else { return }
        for (key, refetch) in refetches {
            _ = try? await settle(key, following: refetch)
        }
    }

    private func replaceWaitingMutations(in scope: MutationScope) -> (updates: [QueryUpdate], mutationKeys: [MutationKey]) {
        guard scope.order == .latestWins, let waiting = waitingMutations[scope.id], !waiting.isEmpty else {
            return ([], [])
        }
        waitingMutations[scope.id] = []
        let replacedIDs = Set(waiting.map(\.id))
        let replacedUpdates = optimisticLayers.filter { replacedIDs.contains($0.id) }.flatMap(\.updates)
        optimisticLayers.removeAll { replacedIDs.contains($0.id) }
        let replacedMutationKeys = trackedMutations.filter { replacedIDs.contains($0.id) }.map(\.key)
        trackedMutations.removeAll { replacedIDs.contains($0.id) }
        for id in replacedIDs {
            mutationDeadlines.removeValue(forKey: id)?.cancel()
        }
        waiting.forEach { $0.turn.resume(returning: false) }
        return (replacedUpdates, replacedMutationKeys)
    }

    private func unsubscribeMutations(_ id: UUID) {
        mutationObservers[id] = nil
    }

    private func removeTrackedMutation(_ id: UUID) -> MutationKey? {
        mutationDeadlines.removeValue(forKey: id)?.cancel()
        guard let index = trackedMutations.firstIndex(where: { $0.id == id }) else { return nil }
        return trackedMutations.remove(at: index).key
    }

    private func settleTrackedMutation<Result: Sendable>(_ id: UUID, outcome: Swift.Result<Result, any Error>) -> MutationKey? {
        guard let index = trackedMutations.firstIndex(where: { $0.id == id }) else { return nil }
        let key = trackedMutations[index].key
        let retention = trackedMutations[index].retention
        switch (outcome, retention) {
        case (_, .whilePending), (.failure, .latestSucceededPerKey):
            trackedMutations.remove(at: index)
            mutationDeadlines.removeValue(forKey: id)?.cancel()
        case (.success(let value), .latestSucceededPerKey):
            lastRevision += 1
            trackedMutations[index].status = .succeeded
            trackedMutations[index].settledAt = now()
            trackedMutations[index].settledRevision = lastRevision
            trackedMutations[index].result = value
            trackedMutations[index].expiresAt = nil
            let supersededIDs = trackedMutations.compactMap { mutation in
                mutation.id != id && mutation.key == key && mutation.settledRevision != nil ? mutation.id : nil
            }
            for supersededID in supersededIDs {
                mutationDeadlines.removeValue(forKey: supersededID)?.cancel()
            }
            trackedMutations.removeAll { supersededIDs.contains($0.id) }
        case (.success(let value), .afterSettlement(let duration)):
            guard duration > 0 else {
                trackedMutations.remove(at: index)
                mutationDeadlines.removeValue(forKey: id)?.cancel()
                return key
            }
            lastRevision += 1
            let settledAt = now()
            trackedMutations[index].status = .succeeded
            trackedMutations[index].settledAt = settledAt
            trackedMutations[index].settledRevision = lastRevision
            trackedMutations[index].result = value
            trackedMutations[index].expiresAt = duration.isFinite ? settledAt.addingTimeInterval(duration) : nil
            scheduleMutationDeadline(for: id)
        case (.failure(let error), .afterSettlement(let duration)):
            guard duration > 0 else {
                trackedMutations.remove(at: index)
                mutationDeadlines.removeValue(forKey: id)?.cancel()
                return key
            }
            lastRevision += 1
            let settledAt = now()
            trackedMutations[index].status = .failed(error)
            trackedMutations[index].settledAt = settledAt
            trackedMutations[index].settledRevision = lastRevision
            trackedMutations[index].result = nil
            trackedMutations[index].expiresAt = duration.isFinite ? settledAt.addingTimeInterval(duration) : nil
            scheduleMutationDeadline(for: id)
        }
        return key
    }

    private func isExpired(_ mutation: TrackedMutation) -> Bool {
        guard let expiresAt = mutation.expiresAt else { return false }
        return now() >= expiresAt
    }

    private func discardExpiredMutations() {
        var expiredKeys: [MutationKey] = []
        trackedMutations.removeAll { mutation in
            guard isExpired(mutation) else { return false }
            mutationDeadlines.removeValue(forKey: mutation.id)?.cancel()
            expiredKeys.append(mutation.key)
            return true
        }
        if !expiredKeys.isEmpty {
            notificationEpoch += 1
            notifyMutationObservers(for: expiredKeys)
        }
    }

    private func currentMutations(matching filter: MutationFilter) -> [MutationRecord] {
        trackedMutations.compactMap { mutation in
            guard !isExpired(mutation), filter.matches(mutation.key) else { return nil }
            return mutation.record
        }
    }

    private func notifyMutationObservers(for keys: [MutationKey]) {
        guard !keys.isEmpty else { return }
        for observer in mutationObservers.values where keys.contains(where: { observer.filter.matches($0) }) {
            observer.emit(currentMutations(matching: observer.filter))
        }
    }

    private func scheduleMutationDeadline(for id: UUID) {
        mutationDeadlines.removeValue(forKey: id)?.cancel()
        guard let mutation = trackedMutations.first(where: { $0.id == id }),
              let expiresAt = mutation.expiresAt else { return }
        let delay = max(0, expiresAt.timeIntervalSince(now()))
        let maxSleepSeconds: TimeInterval = 1_000_000_000
        guard delay < maxSleepSeconds else { return }
        mutationDeadlines[id] = Task { [weak self] in
            try? await Task.sleep(nanoseconds: UInt64(delay * 1_000_000_000))
            guard !Task.isCancelled else { return }
            self?.expireMutation(id)
        }
    }

    private func expireMutation(_ id: UUID) {
        mutationDeadlines[id] = nil
        guard let index = trackedMutations.firstIndex(where: { $0.id == id }),
              isExpired(trackedMutations[index]) else { return }
        let key = trackedMutations.remove(at: index).key
        notificationEpoch += 1
        notifyMutationObservers(for: [key])
    }

    private func takeTurn(_ id: UUID, in scope: MutationScope) async -> Bool {
        guard waitingMutations[scope.id] != nil else {
            waitingMutations[scope.id] = []
            return true
        }
        return await withCheckedContinuation { turn in
            waitingMutations[scope.id, default: []].append(WaitingMutation(id: id, turn: turn))
        }
    }

    private func endTurn(in scope: MutationScope) {
        guard var waiting = waitingMutations[scope.id] else { return }
        guard !waiting.isEmpty else {
            waitingMutations[scope.id] = nil
            return
        }
        let next = waiting.removeFirst()
        waitingMutations[scope.id] = waiting
        next.turn.resume(returning: true)
    }

    private func settleMutation(
        _ id: UUID,
        commits: Bool,
        invalidating filters: [QueryFilter]
    ) -> [QueryKey: Task<FetchOutcome, Never>] {
        guard let index = optimisticLayers.firstIndex(where: { $0.id == id }) else { return [:] }
        let layer = optimisticLayers.remove(at: index)
        let keys = entries.keys.filter { key in layer.updates.contains { $0.filter.matches(key) } }
        for key in keys {
            let isInvalidatedNext = filters.contains { $0.matches(key) }
            guard commits, let entry = entries[key] else {
                if !isInvalidatedNext {
                    notify(key)
                }
                continue
            }
            if entry.revision > layer.revision {
                commit(layer.updates, to: key)
                if !isInvalidatedNext {
                    _ = startInvalidation(.exact(key))
                }
                continue
            }
            commit(layer.updates, to: key)
            guard !isInvalidatedNext else { continue }
            if entry.isFetching, let fetchAgain = entry.fetchAgain {
                fetchAgain(self)
            } else {
                notify(key)
            }
        }
        return filters.reduce(into: [:]) { refetches, filter in
            refetches.merge(startInvalidation(filter)) { _, later in later }
        }
    }

    private func commit(_ updates: [QueryUpdate], to key: QueryKey) {
        guard var entry = entries[key], let data = entry.data, !isExpired(entry),
              let committed = Self.apply(updates, to: data, at: key) else { return }
        entry.data = committed
        entries[key] = entry
        persist(key, asInvalidated: true)
    }

    private func persist(_ key: QueryKey, asInvalidated: Bool = false) {
        guard let entry = entries[key], let encode = entry.encode, let value = entry.data,
              let fetchedAt = entry.dataUpdatedAt else { return }
        let isInvalidated = entry.isInvalidated || asInvalidated
        entries[key]?.persistedAt = fetchedAt
        entries[key]?.isPersistedAsInvalidated = isInvalidated
        let expiresAt = fetchedAt.addingTimeInterval(entry.expiresAfter)
        enqueueWrite(to: [disk(for: entry.storage)]) { disk in
            await disk.write(
                value,
                for: key,
                fetchedAt: fetchedAt,
                expiresAt: expiresAt,
                isInvalidated: isInvalidated,
                encode: encode
            )
        }
    }

    private func enqueueWrite(to disks: [QueryDiskStorage], _ write: @escaping @Sendable (QueryDiskStorage) async -> Void) {
        let previousWrites = pendingWrites
        pendingWrites = Task {
            await previousWrites?.value
            for disk in disks {
                await write(disk)
            }
        }
    }

    private func disk(for storage: QueryStorage) -> QueryDiskStorage {
        storage == .durable ? durableDisk : cacheDisk
    }

    private var disks: [QueryDiskStorage] {
        durableDisk === cacheDisk ? [cacheDisk] : [cacheDisk, durableDisk]
    }

    private func snapshot(of key: QueryKey) -> QuerySnapshot? {
        guard let entry = entries[key] else { return nil }
        let updates = optimisticLayers.flatMap(\.updates)
        let data = entry.data.flatMap { data in
            isExpired(entry) ? nil : Self.apply(updates, to: data, at: key) ?? data
        }
        return QuerySnapshot(
            data: data,
            dataUpdatedAt: entry.dataUpdatedAt,
            dataRevision: data == nil ? nil : entry.dataRevision,
            error: entry.error,
            isFetching: entry.isFetching,
            isInvalidated: entry.isInvalidated
        )
    }

    private func notify(_ key: QueryKey) {
        guard let observers = observers[key], let snapshot = snapshot(of: key) else { return }
        observers.values.forEach { $0.emit(snapshot) }
    }

    private func notifyEntries(matching filters: [QueryFilter]) {
        for key in entries.keys where filters.contains(where: { $0.matches(key) }) {
            notify(key)
        }
    }

    private func collectExpiredEntries() {
        for (key, entry) in entries where observers[key] == nil && !entry.isFetching && isExpired(entry) {
            entries[key] = nil
        }
    }

    private func scheduleDeadline(for key: QueryKey) {
        deadlines.removeValue(forKey: key)?.cancel()
        guard let entry = entries[key], entry.data != nil, let dataUpdatedAt = entry.dataUpdatedAt else { return }
        let now = now()
        let staleAt = dataUpdatedAt.addingTimeInterval(entry.staleAfter)
        let expiresAt = dataUpdatedAt.addingTimeInterval(entry.expiresAfter)
        let notifiesStaleness = observers[key] != nil && !entry.isFetching && staleAt > now
        let deadline = notifiesStaleness ? staleAt : expiresAt
        let delay = max(0, deadline.timeIntervalSince(now))
        deadlines[key] = Task {
            try? await Task.sleep(nanoseconds: UInt64(delay * 1_000_000_000))
            guard !Task.isCancelled else { return }
            deadlines[key] = nil
            reachDeadline(of: key)
        }
    }

    private func reachDeadline(of key: QueryKey) {
        guard let entry = entries[key] else { return }
        let isObserved = observers[key] != nil
        if entry.isFetching {
            discardExpiredData(for: key)
            notify(key)
        } else if !isObserved {
            collectExpiredEntries()
        } else if isExpired(entry) {
            if let fetchAgain = entry.fetchAgain {
                fetchAgain(self)
                return
            }
            discardExpiredData(for: key)
            notify(key)
        } else {
            notify(key)
        }
        scheduleDeadline(for: key)
    }

    private static func apply(_ updates: [QueryUpdate], to data: any Sendable, at key: QueryKey) -> (any Sendable)? {
        var result: (any Sendable)?
        for update in updates where update.filter.matches(key) {
            result = update.transform(result ?? data) ?? result
        }
        return result
    }
}
