import Breeze
import Foundation

struct TestError: Error {}

func eventually(
    timeout: TimeInterval = 1.0,
    pollInterval: TimeInterval = 0.01,
    _ condition: @escaping @MainActor () -> Bool
) async -> Bool {
    let start = Date()
    let pollNanoseconds = UInt64(pollInterval * 1_000_000_000)
    while Date().timeIntervalSince(start) < timeout {
        if await condition() {
            return true
        }
        try? await Task.sleep(nanoseconds: pollNanoseconds)
    }
    return await condition()
}

final class TestClock: @unchecked Sendable {
    private let lock = NSLock()
    private var current = Date(timeIntervalSince1970: 1_000_000)

    var now: Date {
        lock.withLock { current }
    }

    func advance(by interval: TimeInterval) {
        lock.withLock { current += interval }
    }
}

@MainActor
final class StateRecorder<State: Sendable> {
    private(set) var states: [State] = []
    private(set) var isFinished = false
    private var task: Task<Void, Never>?

    init(_ stream: AsyncStream<State>) {
        task = Task { [weak self] in
            for await state in stream {
                self?.states.append(state)
            }
            self?.isFinished = true
        }
    }

    func stop() {
        task?.cancel()
    }
}

@MainActor
final class TestSource {
    var value: String
    var error: Error?
    var isHeld = false
    private(set) var fetchCount = 0
    private(set) var finishedCount = 0
    private var heldFetches: [CheckedContinuation<Void, Never>] = []

    init(value: String) {
        self.value = value
    }

    nonisolated var fetch: @Sendable () async throws -> String {
        { try await self.next() }
    }

    func release() {
        isHeld = false
        heldFetches.forEach { $0.resume() }
        heldFetches.removeAll()
    }

    private func next() async throws -> String {
        fetchCount += 1
        let value = value
        let error = error
        if isHeld {
            await withCheckedContinuation { heldFetches.append($0) }
        }
        defer { finishedCount += 1 }
        try Task.checkCancellation()
        if let error {
            throw error
        }
        return value
    }
}

@MainActor
final class Gate {
    private(set) var isWaiting = false
    private var continuation: CheckedContinuation<Void, Never>?

    func wait() async {
        isWaiting = true
        await withCheckedContinuation { continuation = $0 }
    }

    func open() {
        continuation?.resume()
        continuation = nil
    }
}

@MainActor
final class TestSleeper {
    var isHeld = false
    private(set) var delays: [TimeInterval] = []
    private var held: [UUID: CheckedContinuation<Void, Never>] = [:]

    nonisolated var sleep: @Sendable (TimeInterval) async throws -> Void {
        { delay in try await self.sleep(for: delay) }
    }

    func release() {
        isHeld = false
        let continuations = held.values
        held.removeAll()
        continuations.forEach { $0.resume() }
    }

    private func sleep(for delay: TimeInterval) async throws {
        delays.append(delay)
        if isHeld {
            let id = UUID()
            await withTaskCancellationHandler {
                await withCheckedContinuation { continuation in
                    if Task.isCancelled {
                        continuation.resume()
                    } else {
                        held[id] = continuation
                    }
                }
            } onCancel: {
                Task { @MainActor in self.resume(id) }
            }
        }
        try Task.checkCancellation()
    }

    private func resume(_ id: UUID) {
        held.removeValue(forKey: id)?.resume()
    }
}
