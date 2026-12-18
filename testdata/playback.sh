#!/bin/sh
# Run from the module root after fetching the Go dependencies.
set -eu
: "${FFMPEG_ROOT:?Set FFMPEG_ROOT to the FFmpeg prefix with bin, include and lib}"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
export GOPROXY=off GONOPROXY=none GOTOOLCHAIN=local GOWORK=off PLAYBACK_DIR="$tmp"
unset http_proxy HTTP_PROXY https_proxy HTTPS_PROXY all_proxy ALL_PROXY
duration=72
unset PLAYBACK_FAR PLAYBACK_MINUTE
# Decode a minute before seeking to exercise sustained playback near the
# bitrate limit. Use a focused -run filter for this slower mode.
if [ "${PLAYBACK_STEADY:-0}" = 1 ]; then
    export PLAYBACK_MINUTE=1
    PLAYBACK_LONG=1
fi
# The larger fixture extends past librqbit's 32 MiB FileStream window.
if [ "${PLAYBACK_LONG:-0}" = 1 ]; then
    duration=300
    export PLAYBACK_FAR=1
fi
"$FFMPEG_ROOT/bin/ffmpeg" -v error -f lavfi -i testsrc2=size=640x360:rate=24 \
    -f lavfi -i sine=frequency=440:sample_rate=48000 -t "$duration" -c:v libx264 -threads 2 \
    -preset veryfast -g 24 -keyint_min 24 -sc_threshold 0 -b:v 1600k -c:a aac "$tmp/clip.mp4"
"$FFMPEG_ROOT/bin/ffmpeg" -v error -i "$tmp/clip.mp4" -c copy "$tmp/clip.mkv"
cc -O2 -I"$FFMPEG_ROOT/include" -L"$FFMPEG_ROOT/lib" -Wl,-rpath,"$FFMPEG_ROOT/lib" \
    testdata/player.c -lavformat -lavcodec -lavutil -o "$tmp/player"
# Set NATIVE=1 after native/build-go.sh for a side-by-side decoder run.
# e.g. NATIVE=1 sh testdata/playback.sh -run 'TestNativePlayback/mp4/128/256'
# Set RQBIT=1 as well after building testdata/rqbit with cargo build --release.
# Without RQBIT, PLAYBACK_MAGNET=1 starts from only a v1 hash, while
# PLAYBACK_SWARM=mixed divides the same rate across four distinct peers.
# PLAYBACK_RTT=80ms adds path delay. In mixed mode it sets the second
# peer's RTT (40/80/120/160 ms). All peer addresses remain on loopback.
# To rotate the Go, native and paged-index arms across all six orders:
# NATIVE=1 PLAYBACK_LONG=1 PLAYBACK_RTT=80ms PLAYBACK_COMPARE=1 \
#   sh testdata/playback.sh -run '^TestNativePlayback$/^(mp4|mkv)$/^(128|2048)$/^2048$' -count=6
# Set PLAYBACK_LIBTORRENT to an absolute Python executable with libtorrent
# 2.x bindings to compare Go, native v1 and native hybrid using the same
# private hybrid torrent. The inbound rate includes the proof traffic.
# Add PLAYBACK_MAGNET=1 to allow this loopback seed to serve metadata.
# Both v1 players start with the v1 hash. Hybrid also gets the v2 digest.
if [ "${NATIVE:-0}" = 1 ]; then
    if [ "${RQBIT:-0}" = 1 ]; then
        export RQBIT_BIN="$PWD/testdata/rqbit/target/release/rqbit-baseline"
        test -x "$RQBIT_BIN" || { echo "Missing $RQBIT_BIN" >&2; exit 1; }
    fi
    go test -mod=readonly -tags seikai_native,seikai_compare -timeout=30m -count=1 -v "$@" \
        testdata/playback_test.go testdata/native_test.go testdata/rqbit_test.go
else
    go test -mod=readonly -timeout=15m -count=1 -v "$@" testdata/playback_test.go
fi
