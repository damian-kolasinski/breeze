import Foundation

public enum MutationRetention: Equatable, Sendable {
    case whilePending
    case afterSettlement(TimeInterval)
    case latestSucceededPerKey
}
