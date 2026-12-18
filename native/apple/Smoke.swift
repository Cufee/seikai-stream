// From native/ on macOS, with the archive built:
//   out=$(mktemp -d)
//   swiftc -swift-version 6 -O -I include apple/{SeikaiStream,Smoke}.swift \
//     target/aarch64-apple-darwin/release/libseikai_stream.a -o "$out/smoke"
//   "$out/smoke"
import CryptoKit
import Darwin
import Dispatch
import Foundation

@main
struct Smoke {
    static func main() throws {
        let payload = Data("abc".utf8)
        let uri = "magnet:?xt=urn:btih:AAAQEAYEAUDAOCAJBIFQYDIOB4IBCEQT"
        let missing = try SeikaiSwarm.magnetHybridHash(uri)
        let topic = try SeikaiSwarm.magnetHybridHash(uri + "&xt=urn:btmh:1220" + String(repeating: "AB", count: 32))
        precondition(missing == nil && topic == Data(repeating: 0xab, count: 32))
        var info = Data("d6:lengthi3e4:name5:x.mkv12:piece lengthi16384e6:pieces20:".utf8)
        info.append(contentsOf: Insecure.SHA1.hash(data: payload))
        info.append(0x65)
        let hash = Data(Insecure.SHA1.hash(data: info))
        let torrent = Data("d4:info".utf8) + info + Data("e".utf8)
        let resolving = try SeikaiSwarm(.infoHash(hash), policy: .attachedOnly)
        do {
            try resolving.provideMetadata(Data("de".utf8))
            fatalError("accepted other metadata")
        } catch SeikaiError.invalid {}
        try resolving.provideMetadata(torrent)
        try resolving.provideMetadata(info)
        let resolved = try resolving.waitForMetadata(timeoutMilliseconds: 0)
        precondition(resolved.infoHash == hash)
        resolving.stop()
        let hints = Data("d8:announce3:old13:announce-listll7:udp://a7:udp://bel8:http://cee4:infodee".utf8)
        let tiers = try SeikaiSwarm.trackerTiers(hints)
        precondition(tiers == [["udp://a", "udp://b"], ["http://c"]])

        let swarm = try SeikaiSwarm(.torrent(torrent), policy: .attachedOnly)
        defer { swarm.stop() }
        try checkUploadControls(swarm, torrent: torrent)
        let meta = try swarm.waitForMetadata(timeoutMilliseconds: 0)
        precondition(meta.infoHash == hash && meta.files.count == 1)
        precondition(meta.name == "x.mkv" && !meta.isMultiFile)
        precondition(meta.files[0].name == "x.mkv" && meta.files[0].length == 3)
        let source = SeikaiSwarm.Source.magnet("magnet:?tr=private-passkey")
        precondition(String(reflecting: source) == "SeikaiSwarm.Source[redacted]")
        precondition("\(meta) \(meta.files[0])" == "SeikaiSwarm.Metadata[redacted] SeikaiSwarm.File[redacted]")
        let original = try swarm.infoBytes()
        precondition(original == info)
        do {
            try swarm.addPeer("127.0.0.1:6881")
            fatalError("attached-only swarm accepted a direct connection")
        } catch SeikaiError.policy {}

        // The publisher pin is independent of the received index.
        let pin = Data(base64Encoded: "XNSgx7KQC3p1hpBQA7+DB5z89OEH6hDqqZZL7+FpN7c=")!
        let index = Data("SKI1".utf8) + hash + Data(SHA256.hash(data: payload))
        try swarm.installIndex(index, trustedSHA256: pin)
        let range = try swarm.request(file: 0, offset: 1, length: 2)
        let buffered = try swarm.bufferedBytes(file: 0, offset: 1)
        precondition(buffered == 0)
        do {
            _ = try range.advance(timeoutMilliseconds: 10)
            fatalError("advanced with no peers")
        } catch SeikaiError.timeout {}

        let started = DispatchSemaphore(value: 0)
        let finished = DispatchSemaphore(value: 0)
        DispatchQueue.global().async {
            var bytes = Data(count: 2)
            do {
                _ = try bytes.withUnsafeMutableBytes { buffer in
                    started.signal()
                    return try range.read(into: buffer, timeoutMilliseconds: 10_000)
                }
                fatalError("read unverified bytes")
            } catch SeikaiError.closed {
                finished.signal()
            } catch {
                fatalError("unexpected read error \(error)")
            }
        }
        precondition(started.wait(timeout: .now() + 2) == .success)
        precondition(finished.wait(timeout: .now() + 0.05) == .timedOut)
        range.cancel()
        precondition(finished.wait(timeout: .now() + 2) == .success)
        let stats = try swarm.stats
        precondition(stats.verifiedBytes == 0)
        precondition(stats.acceptedBytes == 0 && stats.readyPeers == 0 && stats.peerDrops == 0)
        guard let metadata = try swarm.nextEvent(), metadata.kind == .metadata,
              let abandoned = try swarm.nextEvent(after: metadata.sequence),
              abandoned.kind == .abandoned, abandoned.sequence > metadata.sequence,
              abandoned.elapsedMicroseconds > 0 else {
            fatalError("missing metadata or cancellation event")
        }
        let next = try swarm.nextEvent(after: abandoned.sequence)
        precondition(next == nil)
        try checkHybrid(payload, classic: swarm)
        try checkPagedIndex(payload)
        print("Swift smoke passed")
    }

    static func checkUploadControls(_ swarm: SeikaiSwarm, torrent: Data) throws {
        for limit: UInt32 in [0, 97] {
            do {
                try swarm.setPeerLimit(limit)
                fatalError("accepted invalid peer limit")
            } catch SeikaiError.invalid {}
        }
        try swarm.setPeerLimit(1)
        let uploaded = try swarm.uploadedBytes
        precondition(uploaded == 0)
        let other = try SeikaiSwarm(.torrent(torrent), policy: .attachedOnly)
        defer { other.stop() }
        do {
            _ = try SeikaiUploadBudget(maxBytes: 0)
            fatalError("accepted empty upload budget")
        } catch SeikaiError.invalid {}
        do {
            let budget = try SeikaiUploadBudget(maxBytes: 32768, bytesPerSecond: 8192)
            try swarm.setUploadBudget(budget)
            try other.setUploadBudget(budget)
            let used = try budget.usedBytes
            precondition(used == 0)
        }
        try swarm.setUploadBudget(nil)
        try other.setUploadBudget(nil)
    }

    static func checkHybrid(_ payload: Data, classic: SeikaiSwarm) throws {
        var info = Data("d9:file treed1:xd0:d6:lengthi3e11:pieces root32:".utf8)
        info.append(contentsOf: SHA256.hash(data: payload))
        info.append(contentsOf: "eee6:lengthi3e12:meta versioni2e4:name1:x12:piece lengthi16384e6:pieces20:".utf8)
        info.append(contentsOf: Insecure.SHA1.hash(data: payload))
        info.append(0x65)
        let torrent = Data("d4:info".utf8) + info + Data("12:piece layersdee".utf8)
        for pin in [Data(count: 31), Data(count: 32)] {
            do {
                _ = try SeikaiSwarm(hybridTorrent: torrent, trustedSHA256: pin, policy: .attachedOnly)
                fatalError("accepted invalid hybrid pin")
            } catch SeikaiError.invalid {}
        }
        let pin = Data(SHA256.hash(data: info))
        let hash = Data(Insecure.SHA1.hash(data: info))
        for (v1, v2) in [(hash, Data(count: 31)), (hash, Data(count: 32)), (Data(count: 20), pin)] {
            do {
                _ = try SeikaiSwarm(hybridHash: v1, trustedSHA256: v2, policy: .attachedOnly)
                fatalError("accepted invalid hybrid digests")
            } catch SeikaiError.invalid {}
        }
        var wrongPin = pin
        wrongPin[0] ^= 1
        let wrong = try SeikaiSwarm(hybridHash: hash, trustedSHA256: wrongPin, policy: .attachedOnly)
        defer { wrong.stop() }
        do {
            try wrong.provideMetadata(info)
            fatalError("accepted hybrid metadata with a mismatched pin")
        } catch SeikaiError.invalid {}

        let resolving = try SeikaiSwarm(hybridHash: hash, trustedSHA256: pin, policy: .attachedOnly)
        defer { resolving.stop() }
        do {
            _ = try resolving.waitForMetadata(timeoutMilliseconds: 0)
            fatalError("returned hybrid metadata before resolving it")
        } catch SeikaiError.timeout {}
        try resolving.provideMetadata(info)
        let resolved = try resolving.waitForMetadata(timeoutMilliseconds: 0)
        precondition(resolved.infoHash == hash && resolved.files.first?.name == "x")

        let swarm = try SeikaiSwarm(hybridTorrent: torrent, trustedSHA256: pin, policy: .attachedOnly)
        defer { swarm.stop() }
        let meta = try swarm.waitForMetadata(timeoutMilliseconds: 0)
        precondition(meta.infoHash == hash)
        precondition(meta.files.count == 1 && meta.files[0].name == "x" && meta.files[0].length == 3)

        var sockets = [Int32](repeating: -1, count: 2)
        precondition(socketpair(AF_UNIX, SOCK_STREAM, 0, &sockets) == 0)
        defer { sockets.filter { $0 >= 0 }.forEach { _ = close($0) } }
        do {
            try classic.attach(connectedSocket: sockets[0], identity: .v2)
            fatalError("v1 swarm accepted v2 attachment")
        } catch SeikaiError.invalid {}
        try swarm.attach(connectedSocket: sockets[0], identity: .v2)
        _ = close(sockets[0])
        sockets[0] = -1
        var timeout = timeval(tv_sec: 2, tv_usec: 0)
        precondition(setsockopt(sockets[1], SOL_SOCKET, SO_RCVTIMEO, &timeout,
                                socklen_t(MemoryLayout<timeval>.size)) == 0)
        var handshake = Data(count: 68)
        let count = handshake.withUnsafeMutableBytes { bytes in
            recv(sockets[1], bytes.baseAddress, bytes.count, MSG_WAITALL)
        }
        precondition(count == 68 && handshake[28..<48].elementsEqual(pin.prefix(20)))
    }

    static func checkPagedIndex(_ payload: Data) throws {
        // A one-entry files list still uses the multi-file layout.
        var info = Data("d5:filesld6:lengthi3e4:pathl5:x.mkveee4:name4:show12:piece lengthi16384e6:pieces20:".utf8)
        info.append(contentsOf: Insecure.SHA1.hash(data: payload))
        info.append(0x65)
        let hash = try SeikaiSwarm.magnetHash("magnet:?xt=urn:btih:EUYDYKWHRYQ6B7NGDMCLHQRX2OMSLSA6")
        precondition(hash == Data(Insecure.SHA1.hash(data: info)))
        let swarm = try SeikaiSwarm(.info(info, expectedHash: hash), policy: .attachedOnly)
        defer { swarm.stop() }
        let meta = try swarm.waitForMetadata(timeoutMilliseconds: 0)
        precondition(meta.name == "show" && meta.isMultiFile && meta.files.count == 1)

        let page = Data(SHA256.hash(data: payload))
        let root = Data("SKI2".utf8) + hash + Data(SHA256.hash(data: page))
        let pin = Data(base64Encoded: "tCCjUhHxibmRihKYFETaQoIEKxI1zsc1dTwi+2mQ6aM=")!
        try swarm.installIndex(root, trustedSHA256: pin)
        let range = try swarm.request(file: 0, offset: 0, length: 3)
        defer { range.cancel() }
        do {
            try swarm.installPage(piece: 0, hashes: Data(count: page.count))
            fatalError("accepted a page that does not match the root")
        } catch SeikaiError.invalid {}
        try swarm.installPage(piece: 0, hashes: page)
    }
}
