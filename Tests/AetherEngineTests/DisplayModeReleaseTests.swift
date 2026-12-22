import Foundation
import Testing
@testable import AetherEngine

/// `releaseDisplayMode()` sends the panel back to its default mode ahead of the stop that ends the session, so a
/// TV's resync blank overlaps the host's exit animation (Pear 2026-12-22). The release holds for the rest of the
/// session and the next load programs the panel again.
@Suite("Display mode release before stop")
struct DisplayModeReleaseTests {
    @Test("the release holds until the next load")
    @MainActor
    func releaseHoldsUntilNextLoad() async throws {
        let engine = try AetherEngine()
        #expect(engine.displayModeReleased == false)
        engine.releaseDisplayMode()
        #expect(engine.displayModeReleased == true)
        engine.releaseDisplayMode()   // twice is harmless
        _ = try? await engine.load(url: URL(fileURLWithPath: "/nonexistent/aether-display-release.mkv"))
        #expect(engine.displayModeReleased == false)
        engine.stop()
    }

    @Test("an idle engine releases without a session")
    @MainActor
    func idleRelease() throws {
        let engine = try AetherEngine()
        engine.releaseDisplayMode()
        engine.stop()
        #expect(engine.state == .idle)
    }
}
