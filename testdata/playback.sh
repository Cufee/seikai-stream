#!/bin/sh
# Run from the module root after fetching the Go dependencies.
set -eu
: "${FFMPEG_ROOT:?Set FFMPEG_ROOT to the FFmpeg prefix with bin, include and lib}"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
export GOPROXY=off GONOPROXY=none GOTOOLCHAIN=local GOWORK=off PLAYBACK_DIR="$tmp"
unset http_proxy HTTP_PROXY https_proxy HTTPS_PROXY all_proxy ALL_PROXY
"$FFMPEG_ROOT/bin/ffmpeg" -v error -f lavfi -i testsrc2=size=640x360:rate=24 \
    -f lavfi -i sine=frequency=440:sample_rate=48000 -t 72 -c:v libx264 -threads 2 \
    -preset veryfast -g 24 -keyint_min 24 -sc_threshold 0 -b:v 1600k -c:a aac "$tmp/clip.mp4"
"$FFMPEG_ROOT/bin/ffmpeg" -v error -i "$tmp/clip.mp4" -c copy "$tmp/clip.mkv"
cc -O2 -I"$FFMPEG_ROOT/include" -L"$FFMPEG_ROOT/lib" -Wl,-rpath,"$FFMPEG_ROOT/lib" \
    testdata/player.c -lavformat -lavcodec -lavutil -o "$tmp/player"
go test -mod=readonly -timeout=15m -count=1 -v "$@" testdata/playback_test.go
