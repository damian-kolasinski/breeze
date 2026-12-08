import Breeze
import Foundation
import Testing

@MainActor
struct QueryPersistenceTests {
    private static let publishedRecordName = "3f246ecbd2f015149cf665a80152ee2bb3b581f77d308e8e5d1865f0baef52cf"
    private static let publishedRecord = """
        YnBsaXN0MDDVAQIDBAUGDQ4PEFNrZXlZZmV0Y2hlZEF0WWV4cGlyZXNBdF1pc0ludmFsaWRhdGVkV3BheWxvYWTSBwgJClRwYXRoWnBhcmFtZXRlcnNZ\
        YXBpL2l0ZW1z0QsMVGRheXNRNzPBzSBDIAAAADPBzSBB9AAAAAhLInBlcnNpc3RlZCIIExchKzlBRktWYGNoanN8fQAAAAAAAAEBAAAAAAAAABEAAAAAAAAA\
        AAAAAAAAAACJ
        """

    private let clock = TestClock()
    private let source = TestSource(value: "fetched")
    private let directory = FileManager.default.temporaryDirectory
        .appendingPathComponent("query-persistence-\(UUID().uuidString)", isDirectory: true)

    @Test
    func restoresARecordInThePublishedFormatWithoutFetching() async throws {
        try writeRecord(try #require(Data(base64Encoded: Self.publishedRecord)))

        let recorder = StateRecorder(makeStore().observe(query()))

        #expect(await eventually { recorder.states.map(\.data) == ["persisted"] })
        #expect(recorder.states.first?.isStale == false)
        #expect(source.fetchCount == 0)
        recorder.stop()
    }

    @Test
    func replacesARecordItCannotReadWithFetchedData() async throws {
        try writeRecord(Data("written by an unknown format".utf8))
        let store = makeStore()

        let recorder = StateRecorder(store.observe(query()))

        #expect(await eventually { recorder.states.last?.data == "fetched" })
        #expect(recorder.states.first?.isLoading == true)
        recorder.stop()
        await store.waitForPendingWrites()
        #expect(makeStore().data(for: query()) == "fetched")
        #expect(source.fetchCount == 1)
    }

    private func makeStore() -> QueryStore {
        QueryStore(directory: directory, now: { [clock] in clock.now }, isRetryable: { _ in false }, refetchTriggers: [])
    }

    private func query() -> Query<String> {
        Query(
            key: QueryKey("api/items", parameters: ["days": "7"]),
            policy: QueryPolicy(staleAfter: 60, expiresAfter: 600),
            persistence: .json,
            fetch: source.fetch
        )
    }

    private func writeRecord(_ data: Data) throws {
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        try data.write(to: directory.appendingPathComponent(Self.publishedRecordName))
    }
}
