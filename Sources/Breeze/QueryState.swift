import Foundation

public struct QueryState<Value: Sendable>: Sendable {
    public let data: Value?
    public let dataUpdatedAt: Date?
    public let error: (any Error)?
    public let isFetching: Bool
    public let isStale: Bool
    let dataRevision: Int?

    public init(data: Value?, dataUpdatedAt: Date?, error: (any Error)?, isFetching: Bool, isStale: Bool) {
        self.init(
            data: data,
            dataUpdatedAt: dataUpdatedAt,
            error: error,
            isFetching: isFetching,
            isStale: isStale,
            dataRevision: nil
        )
    }

    init(data: Value?, dataUpdatedAt: Date?, error: (any Error)?, isFetching: Bool, isStale: Bool, dataRevision: Int?) {
        self.data = data
        self.dataUpdatedAt = dataUpdatedAt
        self.error = error
        self.isFetching = isFetching
        self.isStale = isStale
        self.dataRevision = dataRevision
    }

    public var isLoading: Bool {
        data == nil && isFetching
    }

    public func supersedes(_ mutation: MutationRecord) -> Bool {
        guard data != nil, let dataRevision, let settledRevision = mutation.settledRevision else { return false }
        return dataRevision >= settledRevision
    }
}
