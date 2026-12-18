// Built only by the macOS integration test. Keep this out of app targets.
import AVFoundation
import Foundation

@main
struct Smoke {
    @MainActor
    static func main() async throws {
        let torrent = try Data(contentsOf: URL(fileURLWithPath: CommandLine.arguments[1]))
        let swarm = try SeikaiSwarm(.torrent(torrent), policy: .direct)
        defer { swarm.stop() }
        let file = try swarm.waitForMetadata(timeoutMilliseconds: 0).files[0]

        // With no peer, exercise stop() and owner release while
        // AVFoundation retains its asset and waits for bytes.
        enum Action { case stop, release }
        for action in [Action.stop, .release] {
            var blocked: SeikaiAVAsset? = try SeikaiAVAsset(swarm: swarm, file: file)
            let asset = blocked!.asset
            let loading = Task { try await asset.load(.duration) }
            try await waitForRanges(in: swarm, active: true)
            switch action {
            case .stop: blocked?.stop()
            case .release: blocked = nil
            }
            try await waitForRanges(in: swarm, active: false)
            if case .success = await loading.result { fatalError("loaded without a peer") }
            withExtendedLifetime(blocked) {}
        }

        // Stopping one asset leaves the swarm usable by the next asset.
        try swarm.addPeer(CommandLine.arguments[2])
        let source = try SeikaiAVAsset(swarm: swarm, file: file)
        let (playable, duration) = try await source.asset.load(.isPlayable, .duration)
        precondition(playable && abs(duration.seconds - 18) < 0.01)
        let player = AVPlayer(playerItem: AVPlayerItem(asset: source.asset))
        player.automaticallyWaitsToMinimizeStalling = false
        let generator = AVAssetImageGenerator(asset: source.asset)
        generator.requestedTimeToleranceAfter = .zero
        generator.requestedTimeToleranceBefore = .zero
        for second in [0, 15, 2] {
            let time = CMTime(value: Int64(second), timescale: 1)
            let ok = await player.seek(to: time, toleranceBefore: .zero, toleranceAfter: .zero)
            precondition(ok && player.currentTime() == time)
            let (frame, actualTime) = try await generator.image(at: time)
            precondition(actualTime == time && frame.width == 320 && frame.height == 180)
        }
        player.replaceCurrentItem(with: nil)
        source.stop()
        try await waitForRanges(in: swarm, active: false)
        let stats = try swarm.stats
        precondition(stats.verifiedBytes > 0 && stats.badHashes == 0)
        let coverage = try swarm.cachedBytes(file: 0)
        precondition(coverage > 0 && coverage <= file.length)
        precondition(stats.acceptedBytes > 0 && stats.completePeers == 1)
        var cursor: UInt64 = 0
        var sawFirstByte = false
        while let event = try swarm.nextEvent(after: cursor) {
            precondition(event.sequence > cursor)
            cursor = event.sequence
            if event.kind == .firstByte { sawFirstByte = true }
        }
        precondition(sawFirstByte, "playback did not report a first byte")
        print("\(file.name): seeks and frames at 0, 15, 2s, \(stats.verifiedBytes) verified bytes, \(stats.cancels) cancels")
    }

    static func waitForRanges(in swarm: SeikaiSwarm, active: Bool) async throws {
        for _ in 0..<200 {
            if try (swarm.stats.ranges > 0) == active { return }
            try await Task.sleep(for: .milliseconds(10))
        }
        fatalError("range state did not become active=\(active)")
    }
}
