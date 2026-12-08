import CryptoKit
import Foundation

struct QueryDiskRecord: Codable {
    let key: QueryKey
    let fetchedAt: Date
    let expiresAt: Date
    var isInvalidated: Bool
    let payload: Data
}

struct QueryDiskIndexEntry: Equatable {
    let fetchedAt: Date
    let isInvalidated: Bool
}

struct RestoredQueryData<Value: Sendable>: Sendable {
    let value: Value
    let fetchedAt: Date
    let isInvalidated: Bool
}

actor QueryDiskStorage {
    private(set) var index: [QueryKey: QueryDiskIndexEntry] = [:]
    private let directory: URL
    private let now: @Sendable () -> Date

    init(directory: URL, now: @escaping @Sendable () -> Date) {
        self.directory = directory
        self.now = now
    }

    nonisolated func readNow<Value: Sendable>(
        for key: QueryKey,
        decode: (Data) throws -> Value
    ) -> RestoredQueryData<Value>? {
        guard let record = record(at: fileURL(for: key)), record.expiresAt > now(), record.key == key,
              let value = try? decode(record.payload) else { return nil }
        return RestoredQueryData(value: value, fetchedAt: record.fetchedAt, isInvalidated: record.isInvalidated)
    }

    func write(
        _ value: any Sendable,
        for key: QueryKey,
        fetchedAt: Date,
        expiresAt: Date,
        isInvalidated: Bool,
        encode: @Sendable (any Sendable) throws -> Data
    ) {
        guard let payload = try? encode(value) else { return }
        save(QueryDiskRecord(key: key, fetchedAt: fetchedAt, expiresAt: expiresAt, isInvalidated: isInvalidated, payload: payload))
    }

    func markInvalidated(matching filter: QueryFilter, fetchedBy date: Date) {
        let keys = index.compactMap { key, entry in
            !entry.isInvalidated && entry.fetchedAt <= date && filter.matches(key) ? key : nil
        }
        for key in keys {
            let url = fileURL(for: key)
            guard var record = record(at: url), record.key == key else {
                remove(key, at: url)
                continue
            }
            record.isInvalidated = true
            save(record)
        }
    }

    func remove(matching filter: QueryFilter) {
        var keys = Set(index.keys.filter { filter.matches($0) })
        if filter.isExact {
            keys.insert(QueryKey(filter.path, parameters: filter.parameters))
        }
        for key in keys {
            remove(key, at: fileURL(for: key))
        }
    }

    func removeExpiredRecordsAndIndexTheRest() {
        let fileManager = FileManager.default
        guard let urls = try? fileManager.contentsOfDirectory(at: directory, includingPropertiesForKeys: nil) else { return }
        let now = now()
        for url in urls {
            guard let record = record(at: url), record.expiresAt > now, url == fileURL(for: record.key) else {
                try? fileManager.removeItem(at: url)
                continue
            }
            index[record.key] = QueryDiskIndexEntry(fetchedAt: record.fetchedAt, isInvalidated: record.isInvalidated)
        }
    }

    private func save(_ record: QueryDiskRecord) {
        let encoder = PropertyListEncoder()
        encoder.outputFormat = .binary
        guard let data = try? encoder.encode(record) else { return }
        try? FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        guard (try? data.write(to: fileURL(for: record.key), options: .atomic)) != nil else { return }
        index[record.key] = QueryDiskIndexEntry(fetchedAt: record.fetchedAt, isInvalidated: record.isInvalidated)
    }

    private func remove(_ key: QueryKey, at url: URL) {
        try? FileManager.default.removeItem(at: url)
        index[key] = nil
    }

    private nonisolated func record(at url: URL) -> QueryDiskRecord? {
        guard let data = try? Data(contentsOf: url) else { return nil }
        return try? PropertyListDecoder().decode(QueryDiskRecord.self, from: data)
    }

    private nonisolated func fileURL(for key: QueryKey) -> URL {
        let components = [[key.path]] + key.parameters.sorted { $0.key < $1.key }.map { [$0.key, $0.value] }
        let identity = (try? JSONEncoder().encode(components)) ?? Data(key.path.utf8)
        let name = SHA256.hash(data: identity).map { String(format: "%02x", $0) }.joined()
        return directory.appendingPathComponent(name, isDirectory: false)
    }
}
