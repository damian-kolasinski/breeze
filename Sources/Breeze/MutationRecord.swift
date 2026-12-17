import Foundation

public enum MutationStatus: Sendable {
    case pending
    case succeeded
    case failed(any Error)
}

public struct MutationRecord: Sendable {
    public let id: UUID
    public let key: MutationKey
    public let status: MutationStatus
    public let submittedAt: Date
    public let settledAt: Date?
    let settledRevision: Int?
    private let payloadBox: (any Sendable)?
    private let resultBox: (any Sendable)?

    public init(
        id: UUID = UUID(),
        key: MutationKey,
        status: MutationStatus,
        submittedAt: Date = Date(),
        settledAt: Date? = nil,
        payload: (any Sendable)? = nil,
        result: (any Sendable)? = nil
    ) {
        self.init(
            id: id,
            key: key,
            status: status,
            submittedAt: submittedAt,
            settledAt: settledAt,
            settledRevision: nil,
            payload: payload,
            result: result
        )
    }

    init(
        id: UUID,
        key: MutationKey,
        status: MutationStatus,
        submittedAt: Date,
        settledAt: Date?,
        settledRevision: Int?,
        payload: (any Sendable)?,
        result: (any Sendable)?
    ) {
        self.id = id
        self.key = key
        self.status = status
        self.submittedAt = submittedAt
        self.settledAt = settledAt
        self.settledRevision = settledRevision
        self.payloadBox = payload
        self.resultBox = result
    }

    public var isPending: Bool {
        if case .pending = status { return true }
        return false
    }

    public var isSucceeded: Bool {
        if case .succeeded = status { return true }
        return false
    }

    public var isFailed: Bool {
        if case .failed = status { return true }
        return false
    }

    public var error: (any Error)? {
        if case .failed(let error) = status { return error }
        return nil
    }

    public func payload<Value: Sendable>(as type: Value.Type) -> Value? {
        payloadBox as? Value
    }

    public func result<Value: Sendable>(as type: Value.Type) -> Value? {
        resultBox as? Value
    }
}
