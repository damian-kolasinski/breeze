import Foundation

public struct Query<Value: Equatable & Sendable>: Sendable {
    public let key: QueryKey
    public let policy: QueryPolicy
    public let persistence: QueryPersistence<Value>?
    public let fetch: @Sendable () async throws -> Value

    public init(
        key: QueryKey,
        policy: QueryPolicy,
        persistence: QueryPersistence<Value>? = nil,
        fetch: @escaping @Sendable () async throws -> Value
    ) {
        self.key = key
        self.policy = policy
        self.persistence = persistence
        self.fetch = fetch
    }
}

extension Query {
    var storage: QueryStorage {
        persistence?.storage ?? .cache
    }

    var encode: (@Sendable (any Sendable) throws -> Data)? {
        guard let encode = persistence?.encode else { return nil }
        return { (value: any Sendable) throws -> Data in
            guard let value = value as? Value else { throw CocoaError(.coderInvalidValue) }
            return try encode(value)
        }
    }
}
