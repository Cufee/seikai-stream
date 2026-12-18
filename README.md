# Seikai Stream

Seekable BitTorrent reads for audio and video players. A swarm shares peers and a bounded memory cache across independent byte ranges. Cancel a range on seek and reuse the swarm for the next read. The native core verifies data before returning it to the caller.

| Platform | Package | Entry point |
| --- | --- | --- |
| Go | [Go module](#go) | `stream.NewNativeSession` or `stream.New` |
| Rust | [Cargo dependency](#rust) | `seikai_stream::Swarm` |
| C and C++ | [Static library and headers](#c-and-c) | `sk_open` |
| iOS, macOS, tvOS | [Swift Package Manager](#apple) | `SeikaiSwarm`, `SeikaiAVAsset` |
| Android | [AAR](#android) | `Swarm`, `SwarmDataSource.Factory` |

[Download v0.2.0](https://github.com/Cufee/seikai-stream/releases/tag/v0.2.0) and verify downloaded files against `SHA256SUMS`. The native packages contain the Rust core. The Go module also supports a Go-only build.

## Go

Use Go 1.26.12 or later. Choose one backend for the application.

### Native backend

The release includes static libraries for Linux with glibc and macOS, each for `amd64` and `arm64`. Install the library for the target operating system and architecture. The following commands build for the local machine with cgo and a C compiler.

```sh
go get github.com/Cufee/seikai-stream@v0.2.0
archive="seikai-stream-0.2.0-$(go env GOOS)-$(go env GOARCH).tar.gz"
mkdir -p .seikai
tar -xzf "$archive" -C .seikai
export CGO_ENABLED=1 CGO_LDFLAGS="-L$PWD/.seikai/lib"
go build -tags=seikai_native,seikai_external ./...
```

`seikai_native` selects the native API. `seikai_external` uses an installed archive. To build the library's own tests in a source checkout, run `make -C native go` and use `-tags=seikai_native` alone. To link that build from a separate application, use both tags and point `CGO_LDFLAGS` at the checkout's `native/target/go/$(go env GOOS)_$(go env GOARCH)` directory with `-L`.

The following example opens a trusted torrent with one approved peer. The callback keeps the HTTP handler alive across requests. File indexes are zero-based.

```go
package playback

import (
    "context"
    "net/http"
    "net/netip"
    "time"

    "github.com/Cufee/seikai-stream"
    "github.com/Cufee/seikai-stream/native"
)

func Play(ctx context.Context, torrent []byte, index int, peer netip.AddrPort,
    serve func(http.Handler) error) error {
    swarm, err := native.OpenTorrent(torrent, native.Config{Policy: native.Direct})
    if err != nil {
        return err
    }
    defer swarm.Close()
    if err := swarm.AddPeer(peer); err != nil {
        return err
    }
    session, err := stream.NewNativeSession(ctx, swarm, index, 15*time.Second)
    if err != nil {
        return err
    }
    defer session.Close()
    return serve(session)
}
```

`NewNativeSession` waits for metadata. Media requests start on read or warmup. To open by hash, call `native.OpenHash` with a 20-byte v1 hash and optional cached info bytes. Peer discovery and `swarm.ProvideMetadata` can run concurrently with the wait. [Runnable metadata example](native_session_example_test.go).

### Go backend

```sh
go get github.com/Cufee/seikai-stream@v0.2.0
```

With default build tags, pass an empty [anacrolix/torrent](https://github.com/anacrolix/torrent) client to `stream.New(client, idleTimeout)`. Give the client an exclusive directory and use `storage.NewFileByInfoHash`. Only the engine should add or drop torrents on this client.

Call `engine.Open(ctx, stream.Source{Spec: spec, Index: index})` with a trusted v1 torrent spec. Keep storage opening and data download enabled. Use the native backend for padded multi-file hybrids. Closing the last session drops the torrent. Files can remain on disk. Close the client after all sessions and pending opens have finished.

### HTTP playback

Authorize every request before passing it to a session. Serve one immutable file per URL. The caller handles validators, conditional requests, caching policy and write deadlines. Middleware must preserve `http.ResponseController` support and propagate `http.ErrAbortHandler`.

| Operation | Behavior |
| --- | --- |
| `session.ServeHTTP(w, r)` | Serves GET and metadata-only HEAD. Accepts one byte range per GET. |
| `session.ServePlayback(lease, w, r)` | Reads ahead up to 8 MiB between sequential requests. Cancel the longer-lived lease and active requests when access ends. |
| `session.Warm(ctx, offset)` | Fetches the start, resume position and tail concurrently. Playback can start while warming. |
| `session.Buffered(offset)` | Returns the contiguous verified byte count starting at the offset. |
| `session.Close()` | Cancels the session's reads and releases its resources. A borrowed native swarm stays open. |

`stream.PrepareNative` and `engine.Prepare` accept one to three ranked sources and return the first session to finish warmup. Set an overall deadline on the context.

## Rust

```toml
[dependencies]
seikai-stream = { git = "https://github.com/Cufee/seikai-stream", tag = "v0.2.0" }
```

```rust
use seikai_stream::{Policy, Priority, Swarm};
use std::{io, net::SocketAddr, time::Duration};

fn read_header(torrent: &[u8], peer: SocketAddr, file: usize, dst: &mut [u8]) -> io::Result<usize> {
    let swarm = Swarm::open(torrent, None, 0, Policy::Direct)?;
    swarm.add_peer(peer)?;
    let range = swarm.request(file, 0, dst.len() as u64, Priority::Play)?;
    range.read(dst, Duration::from_secs(15))
}
```

The requested interval must fit the file. A read can return fewer bytes than requested. Keep the swarm alive for subsequent ranges. Drop a range or call `cancel()` to stop it. The optional `tokio` feature adds `AsyncRead`.

## C and C++

Extract the platform archive used by Go. Include [seikai_stream.h](native/include/seikai_stream.h) from `include/` and link `lib/libseikai_stream.a`. On Linux link `-ldl -lm -lpthread` after the archive.

Use `sk_open`, supply peers, then call `sk_wait` for metadata. Create each range with `sk_request`. A positive `sk_read` result is a byte count, zero is EOF and negative values are errors. Interrupt blocking calls with `sk_cancel` or `sk_stop`. Wait for all callers to finish before freeing each handle once.

## Apple

Add `https://github.com/Cufee/seikai-stream.git` to Swift Package Manager at version `0.2.0` and select the `SeikaiStream` product. Swift 6.2 or later is required. Minimum deployment targets are iOS 15, macOS 11 and tvOS 15.

```swift
import AVFoundation
import SeikaiStream

let swarm = try SeikaiSwarm(.torrent(torrentData), policy: .direct)
try swarm.addPeer(endpoint)
let metadata = try swarm.waitForMetadata(timeoutMilliseconds: 15_000)
let source = try SeikaiAVAsset(swarm: swarm, file: metadata.files[fileIndex])
let item = AVPlayerItem(asset: source.asset)
```

Wait for metadata off the main thread. Select a valid non-padding file and retain `source` until the player releases the item. Call `source.stop()` to cancel its ranges. The AVFoundation adapter accepts self-contained MP4 and MOV files with supported codecs. Other players can read ranges directly.

## Android

Use Android API 26 or later. The AARs include `arm64-v8a` and `x86_64`. Add the Internet permission for networking. Choose **one** AAR from the release.

- `SeikaiStream.aar` provides `dev.seikai.stream.Swarm` and byte ranges.
- `SeikaiStream-media3.aar` also provides a Media3 data source. Supply the Media3 dependencies in the application.

```kotlin
dependencies {
    implementation(files("libs/SeikaiStream-media3.aar"))
    implementation("androidx.media3:media3-exoplayer:1.11.1")
    implementation("androidx.media3:media3-datasource:1.11.1")
}
```

```java
Swarm swarm = Swarm.open(torrentData, null, 0, Swarm.Policy.DIRECT);
swarm.addPeer(endpoint);
Swarm.Metadata metadata = swarm.metadata(15_000);
SwarmDataSource.Factory data = new SwarmDataSource.Factory(swarm, fileIndex);
ProgressiveMediaSource.Factory media = new ProgressiveMediaSource.Factory(data);
```

Run blocking calls on a worker thread. Use the selected file's index and a distinct MediaItem URI per file. The URI identifies the transfer. It cannot select a peer or change the file. Release the player before closing the swarm.

## Peer discovery and routing

The native core connects only to peers supplied by the caller. Parsing a magnet or torrent never starts discovery. Treat filenames, trackers and peer hints as untrusted input.

- **Direct connections** accept approved literal IP endpoints. A VPN is optional.
- **Attached connections** use `AttachedOnly` and caller-routed streams. Route DNS, trackers, DHT and peer sockets consistently. Suspend with `Online(false)` before changing routes. Resume with `Online(true)` and supply new connections.
- **Go discovery** on Unix supports [tracker announces](native/tracker), [DHT and candidate admission](native/discovery), and [µTP and MSE adapters](native/transport). Give `discovery.Connect` an address filter in `Allow` and a peer dialer in `PeerDial` or `Dial`. Tracker announces require `Dial`, transfer counters and a real `Announce.Port`.

Set `KnownPublic: true` only for hashes from a trusted public source. DHT always requires this flag. Contacting multiple trackers before metadata arrives also requires it. For a private torrent use only the authorized tracker and its peers.

An attached connection still has to complete the BitTorrent handshake. `Stats.ReadyPeers` counts unchoked peers. `Stats.CompletePeers` counts peers advertising every piece. A peer can be in either group or both. `NextEvent` provides per-observer cursors over the last 64 milestones. Log event kinds and timings. Keep raw magnets, tracker URLs, file paths and peer addresses out of logs.

## Verification and resource limits

The default native cache is 48 MiB per swarm, including incomplete media. Reserve at least one complete piece for v1 verification. Native v1 reads wait for the piece hash before returning any bytes. For hybrid torrents, `OpenHybrid` and `OpenHybridHash` require a trusted SHA-256 info digest. Authenticated block proofs can release individual 16 KiB blocks. Pure v2 swarms are unsupported.

For content you publish, [seikai-index](native/src/bin/seikai-index.rs) builds a block index from trusted source data. Distribute its SHA-256 pin through an authenticated channel. Missing index pages fall back to piece verification.

`SetPeerLimit` accepts 1–96 peers and enables reclamation of stalled slots under demand. Native media uploads are off by default. To share a byte ceiling and optional rate limit across swarms, create one `NewUploadBudget` and call `SetUploadBudget` before attaching peers. Only verified classic v1 data is offered on existing connections.

## Build and test

Run from a writable checkout. Native builds need Rust 1.85 or later, a C compiler, and `llvm-tools-preview` or `llvm-objcopy` for the Go archive. The checks also require `rustfmt` and `clippy`.

```sh
go test -race ./...
make -C native check
make -C native check-vpn
cargo test --manifest-path native/Cargo.toml --release --test pipeline -- --ignored --nocapture
```

The VPN tests use ephemeral local WireGuard devices. The [request-window benchmark](native/tests/pipeline.rs) uses rate-limited loopback peers. [Decoder tests](testdata/playback.sh) use locally generated clips and require FFmpeg development libraries.

See the [native build targets](native/Makefile) for Apple and Android. For a local Swift package, build the XCFramework with `make -C native apple` and add the `native/` directory. Set `TVOS=1` to include tvOS with nightly Rust and `rust-src`. Set `UNIVERSAL=1` to include x86‑64 on supported targets.

Android builds use JDK 21 and the Android NDK. Set `ANDROID_NDK_HOME` and run `make -C native android` or `make -C native android-media3`. The latter builds both AARs and runs a Media3 read test.

To prepare release archives, remap local build and registry paths with Rust's `--remap-path-prefix`. Run [bundle.py](native/bundle.py) with Python 3 and the desired targets, such as `python3 native/bundle.py linux_arm64 darwin_arm64`. It checks for local paths and adds dependency notices from Cargo, the Rust toolchain and, for Android, the NDK. The `apple` and `android` targets require universal builds with all platform variants.

## License

[MIT](LICENSE) covers Seikai Stream. Third-party components retain their own licenses. Binary packages include dependency notices. The optional Go torrent engine uses [anacrolix/torrent](https://github.com/anacrolix/torrent/blob/v1.66.2/LICENSE) under MPL 2.0.
