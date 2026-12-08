public struct Mutation<Result: Sendable>: Sendable {
    public let optimisticUpdates: [QueryUpdate]
    public let invalidates: [QueryFilter]
    public let waitsForRefetches: Bool
    public let scope: MutationScope?
    public let perform: @Sendable () async throws -> Result

    public init(
        optimisticUpdates: [QueryUpdate] = [],
        invalidates: [QueryFilter] = [],
        waitsForRefetches: Bool = false,
        scope: MutationScope? = nil,
        perform: @escaping @Sendable () async throws -> Result
    ) {
        self.optimisticUpdates = optimisticUpdates
        self.invalidates = invalidates
        self.waitsForRefetches = waitsForRefetches
        self.scope = scope
        self.perform = perform
    }
}
