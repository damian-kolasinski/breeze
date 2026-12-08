import Foundation

public struct QueryRetry: Equatable, Sendable {
    public static let standard = QueryRetry(retries: 3, initialDelay: 1, maximumDelay: 30)
    public static let never = QueryRetry(retries: 0, initialDelay: 0, maximumDelay: 0)

    public let retries: Int
    public let initialDelay: TimeInterval
    public let maximumDelay: TimeInterval

    public init(retries: Int, initialDelay: TimeInterval, maximumDelay: TimeInterval) {
        assert(retries >= 0 && initialDelay >= 0 && initialDelay <= maximumDelay, "Retries back off from the initial delay up to the maximum")
        self.retries = max(retries, 0)
        self.initialDelay = max(initialDelay, 0)
        self.maximumDelay = max(maximumDelay, self.initialDelay)
    }

    public func delay(afterFailure failure: Int) -> TimeInterval {
        min(initialDelay * pow(2, Double(failure)), maximumDelay)
    }

    public static func isRetryable(_ error: any Error) -> Bool {
        switch error {
        case is CancellationError:
            false
        case let error as URLError:
            error.code != .cancelled
        default:
            true
        }
    }
}
