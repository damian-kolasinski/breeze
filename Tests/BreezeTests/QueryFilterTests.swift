import Breeze
import Testing

struct QueryFilterTests {
    private let key = QueryKey("api/users/42/followers", parameters: ["query": "ann", "kind": "all"])

    @Test(arguments: ["", "api", "api/users", "api/users/42", "api/users/42/followers", "/api/users/"])
    func matchesKeysAtOrBelowItsPath(path: String) {
        #expect(QueryFilter(path).matches(key))
    }

    @Test(arguments: ["api/user", "api/users/4", "api/users/42/followers/extra", "users"])
    func doesNotMatchKeysOutsideItsPath(path: String) {
        #expect(!QueryFilter(path).matches(key))
    }

    @Test
    func matchesKeysContainingItsParameters() {
        #expect(QueryFilter("api/users", parameters: ["query": "ann"]).matches(key))
        #expect(!QueryFilter("api/users", parameters: ["query": "bob"]).matches(key))
        #expect(!QueryFilter("api/users", parameters: ["page": "1"]).matches(key))
    }

    @Test
    func exactFilterMatchesOnlyTheSameKey() {
        #expect(QueryFilter.exact(key).matches(key))
        #expect(!QueryFilter.exact(QueryKey("api/users/42/followers", parameters: ["query": "ann"])).matches(key))
        #expect(!QueryFilter.exact(QueryKey("api/users/42")).matches(key))
    }
}
