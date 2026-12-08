import Breeze
import Foundation
import Testing

@MainActor
struct QuerySelectTests {
    private let source = TestSource(value: "Ada")
    private let directory = FileManager.default.temporaryDirectory
        .appendingPathComponent("query-select-\(UUID().uuidString)", isDirectory: true)

    @Test
    func deliversTheSliceOnlyWhenItChanges() async throws {
        let store = QueryStore(directory: directory, refetchTriggers: [])
        let recorder = StateRecorder(store.observe(query(), select: { $0.followers }))
        #expect(await eventually { recorder.states == [1] })

        store.setData(Profile(name: "Bea", followers: 1), for: query())
        try await store.refetch(query())
        store.setData(Profile(name: "Bea", followers: 2), for: query())

        #expect(await eventually { recorder.states == [1, 2] })
        recorder.stop()
    }

    @Test
    func readersOfDifferentSlicesOfOneEntryGetOnlyTheirOwnChanges() async {
        let store = QueryStore(directory: directory, refetchTriggers: [])
        let names = StateRecorder(store.observe(query(), select: { $0.name }))
        let followers = StateRecorder(store.observe(query(), select: { $0.followers }))

        #expect(await eventually { names.states == ["Ada"] && followers.states == [1] })
        store.setData(Profile(name: "Bea", followers: 1), for: query())
        store.setData(Profile(name: "Bea", followers: 2), for: query())
        #expect(await eventually { names.states == ["Ada", "Bea"] && followers.states == [1, 2] })
        #expect(source.fetchCount == 1)
        names.stop()
        followers.stop()
    }

    private func query() -> Query<Profile> {
        Query(
            key: QueryKey("api/profile"),
            policy: QueryPolicy(staleAfter: 60, expiresAfter: 600),
            fetch: { [source] in Profile(name: try await source.fetch(), followers: 1) }
        )
    }
}

private nonisolated struct Profile: Equatable, Sendable {
    let name: String
    let followers: Int
}
