public struct MutationKey: Hashable, Codable, Sendable {
    public let path: String
    public let parameters: [String: String]

    public init(_ path: String, parameters: [String: String] = [:]) {
        self.path = path
        self.parameters = parameters
    }
}
