import AVFoundation
import Foundation

/// Keep this object alive for as long as the player uses its asset.
/// Select a file from this swarm's metadata after waiting on a worker thread.
/// Only self-contained movies with AVFoundation-supported codecs can play.
///
///     let source = try SeikaiAVAsset(swarm: swarm, file: file)
///     let player = AVPlayer(playerItem: AVPlayerItem(asset: source.asset))
///     player.automaticallyWaitsToMinimizeStalling = false
///
/// Release the player item and call stop() when done. The swarm can be shared.
public nonisolated final class SeikaiAVAsset {
    public let asset: AVURLAsset
    private let loader: MovieLoader

    public init(swarm: SeikaiSwarm, file: SeikaiSwarm.File,
                readTimeoutMilliseconds: UInt32 = 30_000) throws {
        guard !file.isPadding, file.length > 0, let length = Int64(exactly: file.length),
              readTimeoutMilliseconds > 0 else { throw SeikaiError.invalid }

        // Never interpolate a torrent's untrusted name into a URL.
        let suffix: String
        let type: AVFileType
        if file.name.lowercased().hasSuffix(".mp4") {
            (suffix, type) = ("mp4", .mp4)
        } else if file.name.lowercased().hasSuffix(".mov") {
            (suffix, type) = ("mov", .mov)
        } else {
            throw SeikaiError.invalid
        }
        let url = URL(string: "seikai://movie/\(UUID().uuidString).\(suffix)")!
        asset = AVURLAsset(url: url, options: [
            AVURLAssetReferenceRestrictionsKey: AVAssetReferenceRestrictions.forbidAll.rawValue
        ])
        loader = MovieLoader(swarm: swarm, file: file.index, length: length, url: url,
                             type: type, timeout: readTimeoutMilliseconds)
        asset.resourceLoader.setDelegate(loader, queue: loader.queue)
    }

    /// Asynchronously cancel this asset's ranges and reject future requests.
    /// AVURLAsset.cancelLoading() alone can leave a native read pending.
    public func stop() { loader.stop() }

    deinit { loader.stop() }
}

// AVFoundation's delegate is weak. Only the serial delegate queue touches the
// requests, active table and swarm reference. Workers receive a range and
// return one bounded chunk at a time, even for requests extending to EOF.
private nonisolated final class MovieLoader: NSObject, AVAssetResourceLoaderDelegate, @unchecked Sendable {
    let queue = DispatchQueue(label: "seikai.movie.loader", qos: .userInitiated)
    private let workers = OperationQueue()
    private var swarm: SeikaiSwarm?
    private let file: UInt32
    private let length: Int64
    private let url: URL
    private let type: AVFileType
    private let timeout: UInt32

    private struct Load {
        let request: AVAssetResourceLoadingRequest
        let range: SeikaiRange
        let end: Int64
    }
    private var active: [ObjectIdentifier: Load] = [:]

    init(swarm: SeikaiSwarm, file: UInt32, length: Int64, url: URL,
         type: AVFileType, timeout: UInt32) {
        self.swarm = swarm
        self.file = file
        self.length = length
        self.url = url
        self.type = type
        self.timeout = timeout
        workers.maxConcurrentOperationCount = 4
        workers.qualityOfService = .userInitiated
    }

    func stop() {
        queue.async { [self] in
            swarm = nil
            for load in active.values {
                load.range.cancel()
                if !load.request.isCancelled {
                    load.request.finishLoading(with: URLError(.cancelled))
                }
            }
            active.removeAll()
        }
    }

    func resourceLoader(_ resourceLoader: AVAssetResourceLoader,
                        didCancel request: AVAssetResourceLoadingRequest) {
        active.removeValue(forKey: ObjectIdentifier(request))?.range.cancel()
    }

    func resourceLoader(_ resourceLoader: AVAssetResourceLoader,
                        shouldWaitForLoadingOfRequestedResource request: AVAssetResourceLoadingRequest) -> Bool {
        guard let swarm, request.request.url == url, !request.isCancelled else { return false }

        if let info = request.contentInformationRequest {
            if let allowed = info.allowedContentTypes, !allowed.isEmpty,
               !allowed.contains(type.rawValue) { return false }
            info.contentType = type.rawValue
            info.contentLength = length
            info.isByteRangeAccessSupported = true
        }
        guard let data = request.dataRequest else {
            request.finishLoading()
            return true
        }

        let start = data.requestedOffset
        let offset = data.currentOffset
        guard start >= 0, offset >= start else { return false }
        // Clamp before addition so oversized requests cannot overflow.
        var end = length
        if !data.requestsAllDataToEndOfResource && start < length {
            guard data.requestedLength >= 0 else { return false }
            end = start + min(length - start, Int64(data.requestedLength))
        }
        guard offset < end else {
            request.finishLoading()
            return true
        }

        do {
            let range = try swarm.request(file: file, offset: UInt64(offset),
                                          length: UInt64(end - offset))
            let id = ObjectIdentifier(request)
            active[id] = Load(request: request, range: range, end: end)
            read(id, range: range, remaining: end - offset)
        } catch {
            request.finishLoading(with: error)
        }
        return true
    }

    private func read(_ id: ObjectIdentifier, range: SeikaiRange, remaining: Int64) {
        workers.addOperation { [self] in
            let result = Result {
                var bytes = Data(count: Int(min(remaining, 64 * 1024)))
                let count = try bytes.withUnsafeMutableBytes {
                    try range.read(into: $0, timeoutMilliseconds: timeout)
                }
                guard count > 0 else { throw SeikaiError.io }
                bytes.count = count
                return bytes
            }
            queue.async { [self] in
                // A cancellation can race a completed read, and a later
                // request can reuse the cancelled request's object address.
                guard let load = active[id], load.range === range else { return }
                let request = load.request
                guard !request.isCancelled, let data = request.dataRequest else {
                    active[id] = nil
                    range.cancel()
                    return
                }
                do {
                    data.respond(with: try result.get())
                    if data.currentOffset < load.end {
                        read(id, range: range, remaining: load.end - data.currentOffset)
                    } else {
                        active[id] = nil
                        request.finishLoading()
                    }
                } catch {
                    active[id] = nil
                    request.finishLoading(with: error)
                }
            }
        }
    }
}
