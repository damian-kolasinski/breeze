import Breeze
import Testing

struct MutationFilterTests {
    private let key = MutationKey("api/items/42/flag", parameters: ["kind": "pin", "scope": "all"])

    @Test(arguments: ["", "api", "api/items", "api/items/42", "api/items/42/flag", "/api/items/"])
    func matchesKeysAtOrBelowItsPath(path: String) {
        #expect(MutationFilter(path).matches(key))
    }

    @Test
    func allFilterMatchesAnyKey() {
        #expect(MutationFilter.all.matches(key))
        #expect(MutationFilter.all.matches(MutationKey("other")))
    }

    @Test(arguments: ["api/item", "api/items/4", "api/items/42/flag/extra", "items"])
    func doesNotMatchKeysOutsideItsPath(path: String) {
        #expect(!MutationFilter(path).matches(key))
    }

    @Test
    func matchesKeysContainingItsParameters() {
        #expect(MutationFilter("api/items", parameters: ["kind": "pin"]).matches(key))
        #expect(!MutationFilter("api/items", parameters: ["kind": "mute"]).matches(key))
        #expect(!MutationFilter("api/items", parameters: ["page": "1"]).matches(key))
    }

    @Test
    func exactFilterMatchesOnlyTheSameKey() {
        #expect(MutationFilter.exact(key).matches(key))
        #expect(!MutationFilter.exact(MutationKey("api/items/42/flag", parameters: ["kind": "pin"])).matches(key))
        #expect(!MutationFilter.exact(MutationKey("api/items/42")).matches(key))
    }
}
