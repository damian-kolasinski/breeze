import Foundation
#if canImport(Network)
import Network
#endif
#if canImport(UIKit)
import UIKit
#endif

public struct RefetchTrigger: Sendable {
    private let makeEvents: @Sendable () -> AsyncStream<Void>

    public init(events: @escaping @Sendable () -> AsyncStream<Void>) {
        makeEvents = events
    }

    public func events() -> AsyncStream<Void> {
        makeEvents()
    }
}

extension RefetchTrigger {
    public static var platformDefaults: [RefetchTrigger] {
        var triggers: [RefetchTrigger] = []
        #if canImport(UIKit)
        triggers.append(.appWillEnterForeground)
        #endif
        #if canImport(Network)
        triggers.append(.networkPath)
        #endif
        return triggers
    }

    public static func networkPath(
        updates: @escaping @Sendable () -> AsyncStream<Bool>,
        stableFor delay: TimeInterval = 1,
        sleep: @escaping @Sendable (TimeInterval) async throws -> Void = { try await Task.sleep(nanoseconds: UInt64($0 * 1_000_000_000)) }
    ) -> RefetchTrigger {
        RefetchTrigger {
            AsyncStream { continuation in
                let listening = Task {
                    var waiting: Task<Void, Never>?
                    var isStartingPath = true
                    for await isSatisfied in updates() {
                        waiting?.cancel()
                        waiting = nil
                        guard !isStartingPath else {
                            isStartingPath = false
                            continue
                        }
                        guard isSatisfied else { continue }
                        waiting = Task {
                            guard (try? await sleep(delay)) != nil, !Task.isCancelled else { return }
                            continuation.yield()
                        }
                    }
                    waiting?.cancel()
                    continuation.finish()
                }
                continuation.onTermination = { _ in listening.cancel() }
            }
        }
    }
}

#if canImport(Network)
extension RefetchTrigger {
    public static let networkPath = RefetchTrigger.networkPath(updates: {
        AsyncStream { continuation in
            let monitor = NWPathMonitor()
            monitor.pathUpdateHandler = { path in
                continuation.yield(path.status == .satisfied)
            }
            continuation.onTermination = { _ in monitor.cancel() }
            monitor.start(queue: DispatchQueue(label: "Breeze.RefetchTrigger.networkPath"))
        }
    })
}
#endif

#if canImport(UIKit)
extension RefetchTrigger {
    public static let appWillEnterForeground = RefetchTrigger {
        AsyncStream { continuation in
            let listening = Task { @MainActor in
                for await _ in NotificationCenter.default.notifications(named: UIApplication.willEnterForegroundNotification) {
                    continuation.yield()
                }
                continuation.finish()
            }
            continuation.onTermination = { _ in listening.cancel() }
        }
    }
}
#endif
