public struct MutationScope: Hashable, Sendable {
    public enum Order: Hashable, Sendable {
        case inOrder
        case latestWins
    }

    public let id: String
    public let order: Order

    public static func inOrder(_ id: String) -> MutationScope {
        MutationScope(id: id, order: .inOrder)
    }

    public static func latestWins(_ id: String) -> MutationScope {
        MutationScope(id: id, order: .latestWins)
    }
}
