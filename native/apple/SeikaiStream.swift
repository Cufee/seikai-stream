import CSeikaiStream
import Foundation

public enum SeikaiError: Error, Equatable {
    case invalid, closed, timeout, offline, policy, busy, io
    case unknown(Int32)
}

@discardableResult
private nonisolated func checked(_ status: Int32) throws -> Int {
    switch status {
    case 0...: return Int(status)
    case SK_INVALID.rawValue: throw SeikaiError.invalid
    case SK_CLOSED.rawValue: throw SeikaiError.closed
    case SK_TIMEOUT.rawValue: throw SeikaiError.timeout
    case SK_OFFLINE.rawValue: throw SeikaiError.offline
    case SK_POLICY.rawValue: throw SeikaiError.policy
    case SK_BUSY.rawValue: throw SeikaiError.busy
    case SK_IO.rawValue: throw SeikaiError.io
    default: throw SeikaiError.unknown(status)
    }
}

private nonisolated func copyBytes(_ copy: (UnsafeMutablePointer<UInt8>?, Int) -> Int32) throws -> Data {
    let size = try checked(copy(nil, 0))
    var data = Data(count: size)
    let written = try data.withUnsafeMutableBytes { bytes in
        try checked(copy(bytes.bindMemory(to: UInt8.self).baseAddress, size))
    }
    guard written == size else { throw SeikaiError.io }
    return data
}

/// A lifetime upload allowance shared by all swarms that use it.
public nonisolated final class SeikaiUploadBudget: @unchecked Sendable {
    fileprivate let handle: OpaquePointer

    /// Supply a positive byte limit. A zero rate leaves the upload rate uncapped.
    public init(maxBytes: UInt64, bytesPerSecond: UInt64 = 0) throws {
        var result: OpaquePointer?
        try checked(sk_upload_budget_new(maxBytes, bytesPerSecond, &result))
        guard let result else { throw SeikaiError.io }
        handle = result
    }

    deinit { sk_upload_budget_free(handle) }

    /// Payload committed to frames, including frames interrupted by a lost connection.
    public var usedBytes: UInt64 {
        get throws {
            var bytes: UInt64 = 0
            try checked(withExtendedLifetime(self) { sk_upload_budget_used(handle, &bytes) })
            return bytes
        }
    }
}

/// The native handles are thread-safe. ARC owns the only free operation and
/// every call keeps the handle alive through its return, including during stop.
public nonisolated final class SeikaiSwarm: @unchecked Sendable {
    public enum Source: Sendable, CustomStringConvertible {
        case torrent(Data)
        case info(Data, expectedHash: Data)
        case infoHash(Data)
        case magnet(String)

        /// Never interpolate a magnet or a tracker passkey into a log.
        public var description: String { "SeikaiSwarm.Source[redacted]" }
    }

    public enum Policy: Sendable { case direct, attachedOnly }
    public enum PeerIdentity: Sendable { case v1, v2 }
    public enum Priority: Sendable {
        case play, warm, idle

        fileprivate var value: Int32 {
            switch self {
            case .play: Int32(SK_PLAY.rawValue)
            case .warm: Int32(SK_WARM.rawValue)
            case .idle: Int32(SK_IDLE.rawValue)
            }
        }
    }

    public struct File: Sendable, CustomStringConvertible {
        public var description: String { "SeikaiSwarm.File[redacted]" }
        public let index: UInt32
        /// Untrusted display text. Never use this as a filesystem path.
        public let name: String
        public let offset, length: UInt64
        public let isPadding: Bool
    }

    public struct Metadata: Sendable, CustomStringConvertible {
        public var description: String { "SeikaiSwarm.Metadata[redacted]" }
        public let infoHash: Data
        public let name: String
        public let isMultiFile: Bool
        public let totalLength: UInt64
        public let pieceLength: UInt32
        public let isPrivate: Bool
        public let files: [File]
    }

    public struct Stats: Sendable {
        public let receivedBytes, verifiedBytes, discardedBytes: UInt64
        public let requests, cancels, hedges, badHashes: UInt64
        public let cacheBytes, pendingBytes, peers, ranges: UInt64
        public let acceptedBytes, readyPeers, peerDrops: UInt64
        /// Advertises the entire torrent, including choked peers.
        public let completePeers: UInt64
    }

    public struct Event: Sendable {
        public enum Kind: UInt64, Sendable {
            case metadata = 1, firstByte, abandoned, offline, online, badHash
            /// First accepted, authenticated BEP 52 hashes. Time is measured from swarm open.
            case hybridProof = 7
            /// V1 can serve the data. Add a v2 peer or provide a full .torrent for its hashes.
            case needPieceLayers = 8
        }
        public let sequence: UInt64
        public let kind: Kind
        public let elapsedMicroseconds: UInt64
    }

    private let handle: OpaquePointer

    /// Extract a v1 hash without following any tracker or other URI hint.
    public static func magnetHash(_ uri: String) throws -> Data {
        guard uri.utf8.count <= 65536 else { throw SeikaiError.invalid }
        var digest = [UInt8](repeating: 0, count: 20)
        let status = Data(uri.utf8).withUnsafeBytes { bytes in
            sk_magnet_hash(bytes.bindMemory(to: UInt8.self).baseAddress, bytes.count, &digest)
        }
        try checked(status)
        return Data(digest)
    }

    /// Read the optional SHA-256 topic from a v1 magnet. Missing, malformed
    /// or conflicting topics yield nil. Only trust a pin from a trusted link.
    public static func magnetHybridHash(_ uri: String) throws -> Data? {
        guard uri.utf8.count <= 65536 else { throw SeikaiError.invalid }
        var digest = [UInt8](repeating: 0, count: 32)
        let status = Data(uri.utf8).withUnsafeBytes { bytes in
            sk_magnet_hybrid_hash(bytes.bindMemory(to: UInt8.self).baseAddress, bytes.count, &digest)
        }
        return try checked(status) == 1 ? Data(digest) : nil
    }

    /// Read untrusted BEP 12 tiers from a torrent or UTF-8 magnet without
    /// starting discovery. Validate the URLs before use and never log them.
    public static func trackerTiers(_ source: Data) throws -> [[String]] {
        var buffer = [UInt8](repeating: 0, count: 65536)
        let n = try source.withUnsafeBytes { input in
            try buffer.withUnsafeMutableBufferPointer { output in
                try checked(sk_tracker_hints(input.bindMemory(to: UInt8.self).baseAddress,
                                             input.count, output.baseAddress, output.count))
            }
        }
        guard n <= buffer.count else { throw SeikaiError.io }
        if n == 0 { return [] }
        return String(decoding: buffer.prefix(n), as: UTF8.self)
            .components(separatedBy: "\n\n").map { $0.components(separatedBy: "\n") }
    }

    /// Choose attachedOnly to prohibit direct connections. Hashes are raw
    /// 20-byte v1 digests. A zero cache size uses the native default.
    public init(_ source: Source, policy: Policy, cacheBytes: Int = 0) throws {
        guard cacheBytes >= 0 else { throw SeikaiError.invalid }
        let bytes: Data
        let hash: Data?
        switch source {
        case .torrent(let data): (bytes, hash) = (data, nil)
        case .info(let info, let expected):
            guard !info.isEmpty else { throw SeikaiError.invalid }
            (bytes, hash) = (info, expected)
        case .infoHash(let digest): (bytes, hash) = (Data(), digest)
        case .magnet(let uri): (bytes, hash) = (Data(), try Self.magnetHash(uri))
        }
        if let hash, hash.count != 20 { throw SeikaiError.invalid }
        let mode = policy == .direct ? SK_DIRECT : SK_ATTACHED_ONLY
        var result: OpaquePointer?
        try bytes.withUnsafeBytes { buffer in
            let input = buffer.bindMemory(to: UInt8.self).baseAddress
            func open(_ digest: UnsafePointer<UInt8>?) throws {
                try checked(sk_open(buffer.isEmpty ? nil : input, buffer.count, digest,
                                    cacheBytes, Int32(mode.rawValue), &result))
            }
            if let hash {
                try hash.withUnsafeBytes { try open($0.bindMemory(to: UInt8.self).baseAddress) }
            } else {
                try open(nil)
            }
        }
        guard let result else { throw SeikaiError.io }
        handle = result
    }

    /// Open a full hybrid torrent with an independently trusted 32-byte
    /// SHA-256 digest of its exact bencoded info dictionary. Reserve at
    /// least a piece of cache for peers that serve whole pieces only.
    public init(hybridTorrent: Data, trustedSHA256: Data, policy: Policy,
                cacheBytes: Int = 0) throws {
        guard trustedSHA256.count == 32, cacheBytes >= 0 else { throw SeikaiError.invalid }
        let mode = policy == .direct ? SK_DIRECT : SK_ATTACHED_ONLY
        var result: OpaquePointer?
        let status = hybridTorrent.withUnsafeBytes { bytes in
            trustedSHA256.withUnsafeBytes { pin in
                sk_open_hybrid(bytes.bindMemory(to: UInt8.self).baseAddress, bytes.count,
                               pin.bindMemory(to: UInt8.self).baseAddress,
                               cacheBytes, Int32(mode.rawValue), &result)
            }
        }
        try checked(status)
        guard let result else { throw SeikaiError.io }
        handle = result
    }

    /// Resolve hybrid metadata using its 20-byte v1 digest and an independently
    /// trusted 32-byte SHA-256 digest of the same bencoded info dictionary.
    /// Multi-piece files need v2 peer proofs or piece layers supplied in a full torrent.
    public init(hybridHash: Data, trustedSHA256: Data, policy: Policy,
                cacheBytes: Int = 0) throws {
        guard hybridHash.count == 20, trustedSHA256.count == 32, cacheBytes >= 0 else {
            throw SeikaiError.invalid
        }
        let mode = policy == .direct ? SK_DIRECT : SK_ATTACHED_ONLY
        var result: OpaquePointer?
        let status = hybridHash.withUnsafeBytes { hash in
            trustedSHA256.withUnsafeBytes { pin in
                sk_open_hybrid_hash(hash.bindMemory(to: UInt8.self).baseAddress,
                                    pin.bindMemory(to: UInt8.self).baseAddress,
                                    cacheBytes, Int32(mode.rawValue), &result)
            }
        }
        try checked(status)
        guard let result else { throw SeikaiError.io }
        handle = result
    }

    deinit { sk_free(handle) }

    /// Interrupt all waits and reads. Active ranges keep this swarm alive.
    public func stop() {
        withExtendedLifetime(self) { sk_stop(handle) }
    }

    /// Literal IP and port, e.g. "127.0.0.1:6881" or "[::1]:6881".
    public func addPeer(_ endpoint: String) throws {
        try addPeer(endpoint, identity: .v1)
    }

    /// Choose v2 on a hybrid swarm when the peer expects the truncated v2 info hash.
    public func addPeer(_ endpoint: String, identity: PeerIdentity) throws {
        guard !endpoint.utf8.contains(0) else { throw SeikaiError.invalid }
        try checked(withExtendedLifetime(self) {
            switch identity {
            case .v1: sk_add_peer(handle, endpoint)
            case .v2: sk_add_peer_v2(handle, endpoint)
            }
        })
    }

    /// Pass a connected TCP socket routed by the host (e.g. via VPN).
    /// On success close your descriptor. The duplicate shares nonblocking mode.
    public func attach(connectedSocket fd: Int32) throws {
        try attach(connectedSocket: fd, identity: .v1)
    }

    /// Choose v2 on a hybrid swarm when the peer expects the truncated v2 info hash.
    /// On success close your descriptor. The duplicate shares nonblocking mode.
    public func attach(connectedSocket fd: Int32, identity: PeerIdentity) throws {
        try checked(withExtendedLifetime(self) {
            switch identity {
            case .v1: sk_attach(handle, fd)
            case .v2: sk_attach_v2(handle, fd)
            }
        })
    }

    /// Going offline drops every connection. Reattach sockets after reconnect.
    public func setOnline(_ online: Bool) throws {
        try checked(withExtendedLifetime(self) { sk_online(handle, online ? 1 : 0) })
    }

    /// Enable stalled-peer eviction with a limit in 1...96. A limit below occupancy returns busy.
    public func setPeerLimit(_ limit: UInt32) throws {
        try checked(withExtendedLifetime(self) { sk_set_peer_limit(handle, limit) })
    }

    /// Enable uploads from complete, verified classic v1 pieces in the cache.
    /// Configure this before peers connect or after going offline. Pass nil to disable.
    /// The swarm retains its allowance after the caller releases the budget.
    public func setUploadBudget(_ budget: SeikaiUploadBudget?) throws {
        try checked(withExtendedLifetime((self, budget)) { sk_set_upload_budget(handle, budget?.handle) })
    }

    /// Media bytes written to peer sockets by this swarm.
    public var uploadedBytes: UInt64 {
        get throws {
            var bytes: UInt64 = 0
            try checked(withExtendedLifetime(self) { sk_uploaded(handle, &bytes) })
            return bytes
        }
    }

    public var peerID: Data {
        get throws {
            var bytes = [UInt8](repeating: 0, count: 20)
            try checked(withExtendedLifetime(self) { sk_peer_id(handle, &bytes) })
            return Data(bytes)
        }
    }

    public var stats: Stats {
        get throws {
            var s = sk_stats()
            try checked(withExtendedLifetime(self) { sk_stats_get(handle, &s) })
            return Stats(
                receivedBytes: s.received_bytes, verifiedBytes: s.verified_bytes,
                discardedBytes: s.discarded_bytes, requests: s.requests, cancels: s.cancels,
                hedges: s.hedges, badHashes: s.bad_hashes, cacheBytes: s.cache_bytes,
                pendingBytes: s.pending_bytes, peers: s.peers, ranges: s.ranges,
                acceptedBytes: s.accepted_bytes, readyPeers: s.ready_peers, peerDrops: s.peer_drops,
                completePeers: s.complete_peers)
        }
    }

    /// Poll the last 64 anonymous milestones. Pass back the previous sequence.
    public func nextEvent(after: UInt64 = 0) throws -> Event? {
        var e = sk_event()
        let result = withExtendedLifetime(self) { sk_next_event(handle, after, &e) }
        guard try checked(result) > 0 else { return nil }
        guard let kind = Event.Kind(rawValue: e.kind) else { throw SeikaiError.io }
        return Event(sequence: e.sequence, kind: kind, elapsedMicroseconds: e.elapsed_us)
    }

    /// Supply a provider's torrent or cached info while peer discovery runs.
    /// Verifies the digests supplied at open and wakes metadata waits without redialing.
    public func provideMetadata(_ data: Data) throws {
        let result = withExtendedLifetime(self) {
            data.withUnsafeBytes { bytes in
                sk_provide_metadata(handle, bytes.bindMemory(to: UInt8.self).baseAddress, bytes.count)
            }
        }
        try checked(result)
    }

    /// Blocks a worker thread for metadata. Zero polls. Call stop() from
    /// another thread to interrupt the wait.
    public func waitForMetadata(timeoutMilliseconds: UInt32) throws -> Metadata {
        try withExtendedLifetime(self) {
            let count = try checked(sk_wait(handle, timeoutMilliseconds))
            var hash = [UInt8](repeating: 0, count: 20)
            var total: UInt64 = 0
            var piece: UInt32 = 0
            var privacy: Int32 = 0
            var multi: Int32 = 0
            try checked(sk_meta(handle, &hash, &total, &piece, &privacy, &multi))
            let name = try copyBytes { sk_title(handle, $0, $1) }
            let files = try (0..<UInt32(count)).map { index in
                var offset: UInt64 = 0
                var length: UInt64 = 0
                var padding: Int32 = 0
                try checked(sk_file(handle, index, &offset, &length, &padding))
                let name = try copyBytes { sk_name(handle, index, $0, $1) }
                return File(index: index, name: String(decoding: name, as: UTF8.self),
                            offset: offset, length: length, isPadding: padding != 0)
            }
            return Metadata(infoHash: Data(hash), name: String(decoding: name, as: UTF8.self),
                            isMultiFile: multi != 0, totalLength: total, pieceLength: piece,
                            isPrivate: privacy != 0, files: files)
        }
    }

    /// Exact v1 info dictionary. Requires a successful metadata wait.
    public func infoBytes() throws -> Data {
        try withExtendedLifetime(self) { try copyBytes { sk_info(handle, $0, $1) } }
    }

    /// Install SKI1 or the SKI2 root before the first range. Obtain the
    /// 32-byte SHA-256 pin independently from a trusted publisher.
    public func installIndex(_ index: Data, trustedSHA256: Data) throws {
        guard trustedSHA256.count == 32 else { throw SeikaiError.invalid }
        let result = withExtendedLifetime(self) {
            index.withUnsafeBytes { bytes in
                trustedSHA256.withUnsafeBytes { pin in
                    sk_index(handle, bytes.bindMemory(to: UInt8.self).baseAddress,
                             bytes.count, pin.bindMemory(to: UInt8.self).baseAddress)
                }
            }
        }
        try checked(result)
    }

    /// Optional SKI2 page, addressed by torrent piece, including padding.
    /// Unindexed pieces continue to use their original v1 hashes.
    public func installPage(piece: UInt32, hashes: Data) throws {
        let result = withExtendedLifetime(self) {
            hashes.withUnsafeBytes { bytes in
                sk_page(handle, piece, bytes.bindMemory(to: UInt8.self).baseAddress, bytes.count)
            }
        }
        try checked(result)
    }

    /// All verified bytes currently cached for this file. Can decrease on eviction.
    public func cachedBytes(file: UInt32) throws -> UInt64 {
        let count = withExtendedLifetime(self) { sk_cached(handle, file) }
        if count < 0 { try checked(Int32(clamping: count)) }
        return UInt64(count)
    }

    public func bufferedBytes(file: UInt32, offset: UInt64) throws -> UInt64 {
        let count = withExtendedLifetime(self) { sk_buffered(handle, file, offset) }
        if count < 0 { try checked(Int32(clamping: count)) }
        return UInt64(count)
    }

    /// Offsets are relative to the selected file. To seek, cancel the old
    /// range and request a new one.
    public func request(file: UInt32, offset: UInt64, length: UInt64,
                        priority: Priority = .play) throws -> SeikaiRange {
        var result: OpaquePointer?
        try checked(sk_request(handle, file, offset, length, priority.value, &result))
        guard let result else { throw SeikaiError.io }
        return SeikaiRange(swarm: self, handle: result)
    }
}

/// One reader per range. Run blocking calls on a worker thread. Cancellation
/// is safe from another thread, even while read or advance is blocked.
public nonisolated final class SeikaiRange: @unchecked Sendable {
    private let swarm: SeikaiSwarm
    private let handle: OpaquePointer

    fileprivate init(swarm: SeikaiSwarm, handle: OpaquePointer) {
        self.swarm = swarm
        self.handle = handle
    }

    deinit { sk_range_free(handle) }

    /// Returns verified bytes copied into the caller's buffer or zero at EOF.
    public func read(into buffer: UnsafeMutableRawBufferPointer,
                     timeoutMilliseconds: UInt32) throws -> Int {
        guard !buffer.isEmpty else { throw SeikaiError.invalid }
        return try withExtendedLifetime(self) {
            try buffer.withMemoryRebound(to: UInt8.self) { bytes in
                try checked(sk_read(handle, bytes.baseAddress, bytes.count, timeoutMilliseconds))
            }
        }
    }

    /// Warm the cache without copying. Returns bytes advanced or zero at EOF.
    public func advance(timeoutMilliseconds: UInt32) throws -> Int {
        try withExtendedLifetime(self) { try checked(sk_advance(handle, timeoutMilliseconds)) }
    }

    public func cancel() {
        withExtendedLifetime(self) { sk_cancel(handle) }
    }
}
