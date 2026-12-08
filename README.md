<p align="center"><img src=".github/icon.svg" width="96" alt="Breeze icon"></p>

# Breeze

Async data fetching, caching and persistence for Swift apps. Declare what a screen needs, and Breeze keeps it cached, fresh and on disk.

## Install

Add Breeze with Swift Package Manager:

```swift
// Package.swift
dependencies: [
    .package(url: "https://github.com/damian-kolasinski/breeze.git", branch: "main"),
],
targets: [
    .target(name: "App", dependencies: [.product(name: "Breeze", package: "breeze")]),
]
```

In Xcode, choose **File → Add Package Dependencies…** and paste the repository URL.

## Why Breeze instead of a custom cache

A hand-rolled cache usually starts as a dictionary and a timestamp. Breeze covers the cases that follow:

- **One fetch, many readers.** Screens that ask for the same key at the same moment share one request.
- **Stale-while-revalidate.** Cached data shows immediately, and Breeze refetches when the data goes stale and someone is watching it.
- **Optimistic updates that stay correct.** Breeze rolls back only the update whose mutation failed, and keeps updates that a concurrent fetch would otherwise overwrite.
- **Ordered mutations.** Scopes run writes one at a time in order, or let only the latest one win (for example, a toggle tapped five times).
- **Persistence built in.** Data is restored from disk without a fetch after a relaunch. Use a disposable cache or durable storage per query.
- **Refetch on real events.** Breeze refetches stale queries when the network comes back or the app returns to the foreground, with retry and backoff.
- **Swift concurrency native.** It's `async`/`await` and `AsyncStream` throughout, with `Sendable` types and no Combine or third-party dependencies.

## Use cases

- **Feeds and lists** that open instantly from cache and refresh quietly.
- **Detail screens** that share data with the list they came from, with no second request.
- **Likes, toggles and edits** that feel instant and roll back cleanly on failure.
- **Offline-tolerant apps** that show the last known data and catch up when the connection returns.
- **Drafts and queued writes** that must reach the server in the order the user made them.

## Quick look

```swift
import Breeze

let store = QueryStore(directory: cachesDirectory)

let articles = Query(
    key: QueryKey("articles"),
    policy: QueryPolicy(staleAfter: 60, expiresAfter: 86_400),
    persistence: .json
) {
    try await api.articles()
}

// Cached data right away, then fresh data when it goes stale.
for await state in store.observe(articles) {
    render(state.data, isLoading: state.isLoading, error: state.error)
}

// Update the UI now, send the request, roll back if it fails, then refetch.
try await store.mutate(Mutation(
    optimisticUpdates: [QueryUpdate(QueryFilter("articles"), as: [Article].self) { $0.filter { $0.id != id } }],
    invalidates: [QueryFilter("articles")]
) {
    try await api.deleteArticle(id)
})
```

## License

MIT. See [LICENSE](LICENSE).
