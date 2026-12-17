public struct Mutation<Result: Sendable>: Sendable {
    public let key: MutationKey?
    public let payload: (any Sendable)?
    public let retention: MutationRetention
    public let optimisticUpdates: [QueryUpdate]
    public let invalidates: [QueryFilter]
    public let waitsForRefetches: Bool
    public let scope: MutationScope?
    public let perform: @Sendable () async throws -> Result

    public init(
        key: MutationKey? = nil,
        payload: (any Sendable)? = nil,
        retention: MutationRetention = .whilePending,
        optimisticUpdates: [QueryUpdate] = [],
        invalidates: [QueryFilter] = [],
        waitsForRefetches: Bool = false,
        scope: MutationScope? = nil,
        perform: @escaping @Sendable () async throws -> Result
    ) {
        self.key = key
        self.payload = payload
        self.retention = retention
        self.optimisticUpdates = optimisticUpdates
        self.invalidates = invalidates
        self.waitsForRefetches = waitsForRefetches
        self.scope = scope
        self.perform = perform
    }
}
