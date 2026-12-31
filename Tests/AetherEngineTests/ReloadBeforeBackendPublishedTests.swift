import Testing
@testable import AetherEngine

/// A rebuild that lands while the first load is still opening its host (the host's audio pick at
/// startup) must reopen on the route the dispatch chose, not on AVPlayer by default. Seen on an
/// H.264 High 10 + Opus MKV: dispatch said software, the startup audio pick read `.none`, rebuilt
/// native, and the picture stayed black.
struct ReloadBeforeBackendPublishedTests {

    @Test("a published backend decides the rebuild's host")
    func publishedBackendWins() {
        #expect(VideoRoutingPolicy.reloadStartsOnSoftware(backend: .software, routedSoftwareAtLoad: nil))
        #expect(VideoRoutingPolicy.reloadStartsOnSoftware(backend: .software, routedSoftwareAtLoad: false))
        #expect(!VideoRoutingPolicy.reloadStartsOnSoftware(backend: .native, routedSoftwareAtLoad: true))
        #expect(!VideoRoutingPolicy.reloadStartsOnSoftware(backend: .audio, routedSoftwareAtLoad: true))
    }

    @Test("before the backend is published, the dispatch's route stands")
    func dispatchRouteStandsIn() {
        #expect(VideoRoutingPolicy.reloadStartsOnSoftware(backend: .none, routedSoftwareAtLoad: true))
        #expect(!VideoRoutingPolicy.reloadStartsOnSoftware(backend: .none, routedSoftwareAtLoad: false))
    }

    @Test("with no route settled yet, the rebuild keeps the old default")
    func nothingSettledStaysNative() {
        #expect(!VideoRoutingPolicy.reloadStartsOnSoftware(backend: .none, routedSoftwareAtLoad: nil))
    }
}
