import Foundation

struct QuerySnapshot: Sendable {
    let data: (any Sendable)?
    let dataUpdatedAt: Date?
    let dataRevision: Int?
    let error: (any Error)?
    let isFetching: Bool
    let isInvalidated: Bool
}

extension QueryState {
    init(_ snapshot: QuerySnapshot, policy: QueryPolicy, now: Date) {
        let data = snapshot.data as? Value
        self.init(
            data: data,
            dataUpdatedAt: data == nil ? nil : snapshot.dataUpdatedAt,
            error: snapshot.error,
            isFetching: snapshot.isFetching,
            isStale: snapshot.isInvalidated || (snapshot.dataUpdatedAt.map { now.timeIntervalSince($0) >= policy.staleAfter } ?? true),
            dataRevision: data == nil ? nil : snapshot.dataRevision
        )
    }
}
