#!/bin/bash
# Package release static libraries for SwiftPM or direct use from Xcode.
# TVOS=1 requires both tvOS slices. UNIVERSAL=1 adds x86_64 where supported.
set -euo pipefail

native=$(cd "$(dirname "$0")/.." && pwd)
target=${1:-${CARGO_TARGET_DIR:-$native/target}}
output=${2:-$native/dist/CSeikaiStream.xcframework}

if [[ $# -gt 2 || $output != *.xcframework ]]; then
    echo "Usage: $0 [cargo-target-dir] [output.xcframework]" >&2
    exit 2
fi

parent=$(dirname "$output")
mkdir -p "$parent"
# Replace only a complete, previously packaged framework.
if [[ -e $output || -L $output ]]; then
    if [[ -L $output || ! -f $output/Info.plist ||
          ( ! -f $output/macos-arm64/libseikai_stream.a &&
            ! -f $output/macos-arm64_x86_64/libseikai_stream.a ) ]]; then
        echo "Refusing to replace an unrelated output at $output" >&2
        exit 1
    fi
fi
stage=$(mktemp -d "$parent/.seikai.XXXXXXXX")
cleanup() {
    if [[ -d $stage/previous && ! -e $output ]]; then
        mv "$stage/previous" "$output" || return
    fi
    rm -rf "$stage"
}
trap cleanup EXIT

args=()
for platform in darwin ios ios-sim tvos tvos-sim; do
    archive="$target/aarch64-apple-$platform/release/libseikai_stream.a"
    if [[ $platform == tvos* && ${TVOS:-auto} == 0 ]]; then
        continue
    fi
    if [[ ! -f $archive ]]; then
        if [[ $platform == tvos* && ${TVOS:-auto} == auto ]]; then
            echo "Skipping absent optional archive $archive" >&2
            continue
        fi
        echo "Missing archive $archive" >&2
        exit 1
    fi
    if [[ ${UNIVERSAL:-0} == 1 && ( $platform == darwin || $platform == *-sim ) ]]; then
        intel="$target/x86_64-apple-${platform%-sim}/release/libseikai_stream.a"
        mkdir -p "$stage/$platform"
        fat="$stage/$platform/libseikai_stream.a"
        xcrun lipo -create "$archive" "$intel" -output "$fat"
        archive="$fat"
    fi
    args+=(-library "$archive" -headers "$native/include")
done
xcodebuild -create-xcframework "${args[@]}" -output "$stage/CSeikaiStream.xcframework"
cp "$native/LICENSE" "$stage/CSeikaiStream.xcframework/LICENSE"
if [[ -e $output ]]; then
    mv "$output" "$stage/previous"
fi
mv "$stage/CSeikaiStream.xcframework" "$output"
echo "Packaged $output"
