# Seikai Stream

Serve a file from a torrent as a seekable Go `http.Handler`. A player can read the container index, start playback and jump to a different position without downloading the whole file. Each HTTP request gets its own reader, so canceling a seek leaves other reads alone.

The library serves verified bytes as-is. Your application chooses the file, controls access and decides how long to keep it open. No server, transcoder or account system is included.

## Install

Use Go 1.26 or later. Run both commands in your application's module. Go ignores `replace` directives in dependencies, so **set the torrent fork in your own `go.mod` first**. This replacement affects every use of `github.com/anacrolix/torrent` in your build.

```sh
go mod edit -replace=github.com/anacrolix/torrent=github.com/5rahim/torrent@v0.1.6
go get github.com/Cufee/seikai-stream@v0.1.0
```

## Keep one session open across seeks

Give `stream.New` an empty `*torrent.Client` that no other code uses to add or drop torrents. Enable `CancelUnwantedRequests` and isolate files by infohash with `cfg.DefaultStorage = storage.NewFileByInfoHash(dir)`. Use a private directory with a single writer. The [local peer fixture](testdata/peers/peers.go) shows a loopback-only setup.

```go
package playback

import (
    "context"
    "time"

    stream "github.com/Cufee/seikai-stream"
    "github.com/anacrolix/torrent"
)

// Create the engine once with stream.New(client, 15*time.Second).
func prepare(ctx context.Context, engine *stream.Engine, spec *torrent.TorrentSpec, index int) (*stream.Session, error) {
    ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
    defer cancel()
    return engine.Prepare(ctx, []stream.Source{{Spec: spec, Index: index}})
}
```

Pass a trusted spec with a v1 infohash and a zero-based `Torrent.Files()` index. Leave `DeferStorageOpen` and `DisallowDataDownload` false. The engine relies on the client opening storage automatically. Pure v2 torrents and padded multi-file hybrids are unsupported. The pinned fork can time out on later files in a padded hybrid even when the data is available.

Mount the returned session behind authorization. Keep it alive across requests, then call `session.Close()` when playback expires. Closing the last session drops the torrent but may leave files on disk. Drain opens and close all sessions before closing the client, then close your custom store.

| Call | What it waits for |
| --- | --- |
| `engine.Open(ctx, src)` | Metadata only. It requests no media from peers. |
| `session.Warm(ctx, resumeByte)` | Up to 128 KiB at the start and resume position, plus the last 64 KiB, rounded out to verified pieces. Use zero for a fresh start. Playback can begin while this runs. |
| `engine.Prepare(ctx, ranked)` | The first successful open and warm among one to three sources. Starts the next after three seconds or when all earlier attempts fail. Cancels and joins the rest. |
| `session.Buffered(offset)` | No network wait. Returns contiguous verified bytes up to the next hole or file end. It cannot tell you how many seconds will decode. |

`session.File()` identifies the representation by infohash, index, length and media type. If you reopen it, compare the whole descriptor before reusing the URL. MIME type comes from the extension. Warming a file cannot guarantee codec support or that the index fits in the requested windows.

## Read ahead between requests

`session.ServeHTTP(w, r)` stops downloading for that request when it finishes. For an active player that fetches a series of small ranges, use `session.ServePlayback(lease, w, r)` instead. Authorize each GET first. Cancel both the request and the longer-lived `lease` context on revocation. Put the access deadline on the request. Use one session per playback, and keep ordinary probes and preloads on the default path.

After two adjacent successful ranges of at least 64 KiB each, a 150 ms gap lets the session fetch up to 8 MiB beyond the response, rounded down to a piece boundary. A new playback GET cancels this work without interrupting other responses. The window stops at the earliest of the request deadline, lease cancellation, session close or five seconds after the response. A canceled or failed GET cannot start a new window. This fills the torrent cache only. The player still controls its own playback buffer.

## HTTP and network boundaries

- `HEAD` returns metadata. `GET` supports full responses and single closed, open-ended or suffix byte ranges. Invalid or multiple ranges return 416. Requests with bodies are rejected. Handle conditional requests and validators outside the session, and disable transformations such as compression.
- Set a total deadline on preparation. The read timeout (default 15 seconds) resets on progress. Before headers, a timeout returns 504 and other read failures return 503. After headers, let `http.ErrAbortHandler` propagate so the player can detect a truncated transfer. HTTP middleware must preserve `http.ResponseController` deadlines, for example via `Unwrap`. Configure write timeouts, including `HTTP2.WriteByteTimeout` for HTTP/2.
- Only stream media you have permission to share. Restrict discovery and outbound connections. Do not pass user-supplied trackers, web seeds, peer addresses, DHT nodes or source URLs through unchecked. A client can merge connection hints for the same hash. Keep trust domains separate and bound disk usage, peer counts and concurrent requests. Cancellation cannot interrupt synchronous disk operations.

## Test playback locally

```sh
go test -race ./...
```

The tests use temporary files and TCP peers on loopback. They cover magnet resolution, file boundaries, overlapping seeks, stale cache data, slow candidates, timeouts and blocked writes.

For a decoded-video check, use a C compiler and an FFmpeg installation with libx264, shared libraries and development headers. Set `FFMPEG_ROOT` to the prefix containing `bin`, `include` and `lib`. After the Go dependencies are cached, run from the repository root:

```sh
sh testdata/playback.sh -run 'TestPlayback/mp4/256'
sh testdata/playback.sh  # full MP4 and MKV matrix
```

The script generates a 72-second H.264/AAC pattern at 24 fps. Each run uses a fresh cache and a local seeder with 128 KiB pieces at 144, 256 or 2048 KiB/s. The decoder checks timestamps and pixel checksums for 170 video frames against the original file, including jumps to 55, 16 and 43 seconds. The `scrub` case abandons two ranges 100 ms apart before jumping back to the start.

`second_ms` measures time from preparation through **24 consecutive decoded frames**. `server_write_ms` measures the first HTTP body write. `modeled_stall_ms` estimates extra wait over six seconds if presentation starts when the first second is ready. The scrub timings start at the final jump. These are headless video measurements, excluding peer discovery, audio playback and display latency.

## License

[MIT](LICENSE) covers this project's code. Dependencies keep their own licenses. The [torrent fork](https://github.com/5rahim/torrent/tree/v0.1.6) and several related packages use [MPL 2.0](https://github.com/5rahim/torrent/blob/v0.1.6/LICENSE). If you distribute binaries, preserve applicable notices and tell recipients where to obtain the corresponding MPL-covered source, including changes to covered files.

Check the dependency set for your build. The CGO-enabled build can include `github.com/go-llsqlite/adapter`, whose pinned module has no top-level license file. Verify its terms before redistributing or use `CGO_ENABLED=0` on Linux to exclude it. The optional decoder test uses your local FFmpeg build under its own terms. The library ships no media or binaries.
