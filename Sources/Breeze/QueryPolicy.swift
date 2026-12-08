import Foundation

public struct QueryPolicy: Equatable, Sendable {
    public let staleAfter: TimeInterval
    public let expiresAfter: TimeInterval
    public let retry: QueryRetry

    public init(staleAfter: TimeInterval, expiresAfter: TimeInterval, retry: QueryRetry = .standard) {
        assert(staleAfter <= expiresAfter, "Data must stay usable while it is stale")
        self.staleAfter = min(staleAfter, expiresAfter)
        self.expiresAfter = expiresAfter
        self.retry = retry
    }
}
