#!/bin/sh
# Run after ./build.sh. Requires JDK 21 (JAVA_HOME or PATH) and mktemp.
# Usage: ./package.sh [jniLibs-directory [output.aar]]
# Defaults relative to native/: target/android/jniLibs and dist/SeikaiStream.aar.
# Apps using direct networking must declare android.permission.INTERNET.
# For a combined AAR, set MEDIA3_CLASSPATH to the Android and Media3
# compile classpath. The host app supplies Media3 at runtime.
set -eu
if [ "$#" -gt 2 ]; then
    echo "Usage: $0 [jniLibs-directory [output.aar]]" >&2
    exit 2
fi
here=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
jni=${1:-$here/../target/android/jniLibs}
name=SeikaiStream
if [ -n "${MEDIA3_CLASSPATH:-}" ]; then name=SeikaiStream-media3; fi
out=${2:-$here/../dist/$name.aar}
if [ -d "$out" ]; then
    echo "Expected an output file, got directory $out" >&2
    exit 1
fi

bin=${JAVA_HOME:+$JAVA_HOME/bin/}
dest=$(dirname -- "$out")
mkdir -p "$dest"
tmp=$(mktemp -d "$dest/.seikai.XXXXXXXX")
trap 'rm -rf "$tmp"' EXIT
aar="$tmp/aar"
mkdir -p "$aar/META-INF" "$tmp/classes"
cp "$here/../LICENSE" "$aar/META-INF/LICENSE"
abis=arm64-v8a
if [ "${UNIVERSAL:-0}" = 1 ]; then abis="$abis x86_64"; fi
for abi in $abis; do
    lib="$jni/$abi/libseikai_stream.so"
    if [ ! -f "$lib" ] || [ ! -s "$lib" ]; then
        echo "Missing or empty $lib. Run build.sh first." >&2
        exit 1
    fi
    mkdir -p "$aar/jni/$abi"
    cp "$lib" "$aar/jni/$abi/"
done
cp "$here/src/main/AndroidManifest.xml" "$aar/"
cp "$here/consumer-rules.pro" "$aar/proguard.txt"
set -- "$here/src/main/java/dev/seikai/stream/Swarm.java"
if [ -n "${MEDIA3_CLASSPATH:-}" ]; then
    set -- -cp "$MEDIA3_CLASSPATH" "$@" "$here/media3/src/main/java/dev/seikai/stream/SwarmDataSource.java"
fi
"${bin}javac" -encoding UTF-8 --release 8 -Xlint:all,-options -Werror -d "$tmp/classes" "$@"
pack() {
    "${bin}jar" --create --no-manifest --date=2000-01-01T00:00:00Z --file "$1" -C "$2" .
}
pack "$aar/classes.jar" "$tmp/classes"
pack "$tmp/SeikaiStream.aar" "$aar"
mv "$tmp/SeikaiStream.aar" "$out"
