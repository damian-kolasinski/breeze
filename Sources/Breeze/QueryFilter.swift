public struct QueryFilter: Hashable, Sendable {
    public let path: String
    public let parameters: [String: String]
    public let isExact: Bool

    public init(_ path: String, parameters: [String: String] = [:]) {
        self.init(path: path, parameters: parameters, isExact: false)
    }

    public static func exact(_ key: QueryKey) -> QueryFilter {
        QueryFilter(path: key.path, parameters: key.parameters, isExact: true)
    }

    private init(path: String, parameters: [String: String], isExact: Bool) {
        self.path = path
        self.parameters = parameters
        self.isExact = isExact
    }

    public func matches(_ key: QueryKey) -> Bool {
        if isExact {
            return key.path == path && key.parameters == parameters
        }
        return key.path.split(separator: "/").starts(with: path.split(separator: "/"))
            && parameters.allSatisfy { key.parameters[$0.key] == $0.value }
    }
}
