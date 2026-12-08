import Foundation

public enum QueryStorage: Sendable {
    case cache
    case durable
}

public struct QueryPersistence<Value: Sendable>: Sendable {
    let encode: @Sendable (Value) throws -> Data
    let decode: @Sendable (Data) throws -> Value
    let storage: QueryStorage

    public init(
        storage: QueryStorage = .cache,
        encode: @escaping @Sendable (Value) throws -> Data,
        decode: @escaping @Sendable (Data) throws -> Value
    ) {
        self.storage = storage
        self.encode = encode
        self.decode = decode
    }
}

extension QueryPersistence where Value: Codable {
    public static var json: QueryPersistence<Value> {
        json(storage: .cache)
    }

    public static func json(storage: QueryStorage) -> QueryPersistence<Value> {
        QueryPersistence(
            storage: storage,
            encode: { try JSONEncoder().encode($0) },
            decode: { try JSONDecoder().decode(Value.self, from: $0) }
        )
    }
}
