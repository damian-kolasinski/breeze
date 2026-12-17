@MainActor
public protocol QueryCache: Sendable {
    func observe<Value>(_ query: Query<Value>, refetchesOnTriggers: Bool) -> AsyncStream<QueryState<Value>>
    func observe<Value>(
        _ query: Query<Value>,
        mutations filter: MutationFilter,
        refetchesOnTriggers: Bool
    ) -> AsyncStream<(QueryState<Value>, [MutationRecord])>
    func observeMutations(_ filter: MutationFilter) -> AsyncStream<[MutationRecord]>
    func mutations(matching filter: MutationFilter) -> [MutationRecord]
    @discardableResult
    func refetch<Value>(_ query: Query<Value>) async throws -> Value
    func fetch<Value>(_ query: Query<Value>, ifStale: StaleRead) async throws -> Value
    func data<Value>(for query: Query<Value>) -> Value?
    func setData<Value>(_ value: Value, for query: Query<Value>)
    func setData<Value>(for query: Query<Value>, update: (Value?) -> Value?)
    @discardableResult
    func mutate<Result>(_ mutation: Mutation<Result>) async throws -> Result
    func invalidate(_ filter: QueryFilter, waitsForRefetches: Bool) async
    func remove(_ filter: QueryFilter) async
}

extension QueryCache {
    public func observe<Value>(_ query: Query<Value>) -> AsyncStream<QueryState<Value>> {
        observe(query, refetchesOnTriggers: true)
    }

    public func observe<Value>(
        _ query: Query<Value>,
        mutations filter: MutationFilter
    ) -> AsyncStream<(QueryState<Value>, [MutationRecord])> {
        observe(query, mutations: filter, refetchesOnTriggers: true)
    }

    public func invalidate(_ filter: QueryFilter) async {
        await invalidate(filter, waitsForRefetches: false)
    }

    public func observe<Value, Slice: Equatable & Sendable>(
        _ query: Query<Value>,
        refetchesOnTriggers: Bool = true,
        select: @escaping @Sendable (Value) -> Slice
    ) -> AsyncStream<Slice> {
        let states = observe(query, refetchesOnTriggers: refetchesOnTriggers)
        return AsyncStream { continuation in
            let task = Task {
                var last: Slice?
                for await state in states {
                    guard let slice = state.data.map(select), slice != last else { continue }
                    last = slice
                    continuation.yield(slice)
                }
                continuation.finish()
            }
            continuation.onTermination = { _ in task.cancel() }
        }
    }

    public func setData<Value, ID>(_ values: [Value], by id: KeyPath<Value, ID>, for query: (ID) -> Query<Value>) {
        for value in values {
            setData(value, for: query(value[keyPath: id]))
        }
    }
}
