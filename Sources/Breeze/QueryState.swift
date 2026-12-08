import Foundation

public struct QueryState<Value: Sendable>: Sendable {
    public let data: Value?
    public let dataUpdatedAt: Date?
    public let error: (any Error)?
    public let isFetching: Bool
    public let isStale: Bool

    public init(data: Value?, dataUpdatedAt: Date?, error: (any Error)?, isFetching: Bool, isStale: Bool) {
        self.data = data
        self.dataUpdatedAt = dataUpdatedAt
        self.error = error
        self.isFetching = isFetching
        self.isStale = isStale
    }

    public var isLoading: Bool {
        data == nil && isFetching
    }
}
