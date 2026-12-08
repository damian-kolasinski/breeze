public struct QueryUpdate: Sendable {
    let filter: QueryFilter
    let transform: @Sendable (any Sendable) -> (any Sendable)?

    public init<Value: Sendable>(_ filter: QueryFilter, as type: Value.Type, transform: @escaping @Sendable (Value) -> Value) {
        self.filter = filter
        self.transform = { data in (data as? Value).map { transform($0) } }
    }
}
