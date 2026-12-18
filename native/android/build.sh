#!/bin/sh
# Set UNIVERSAL=1 to include the x86_64-linux-android build.
# Usage: ANDROID_NDK_HOME=/path/to/ndk ./build.sh /path/to/app/src/main/jniLibs
# Add android/src/main/java to the app Java sources, or run ./package.sh
# after ./build.sh with no arguments to produce native/dist/SeikaiStream.aar.
set -eu
here=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
ndk=${ANDROID_NDK_HOME:-${ANDROID_NDK_ROOT:-}}
: "${ndk:?Set ANDROID_NDK_HOME to the Android NDK installation directory}"
case "$(uname -s)" in
    Darwin) host=darwin-x86_64 ;;
    Linux) host=linux-x86_64 ;;
    *) echo "Build on macOS or Linux" >&2; exit 1 ;;
esac
out=${1:-$here/../target/android/jniLibs}
build_jni() {
    cc="$ndk/toolchains/llvm/prebuilt/$host/bin/$1-linux-android26-clang"
    archive="$here/../target/$1-linux-android/release/libseikai_stream.a"
    dest="$out/$2"
    mkdir -p "$dest"
    "$cc" -std=c11 -Wall -Wextra -Werror -O2 -fPIC -fvisibility=hidden -shared \
        -ffile-prefix-map="$here"=android -I"$here/../include" "$here/seikai_jni.c" "$archive" \
        -Wl,-soname,libseikai_stream.so,--exclude-libs,ALL,--gc-sections,--strip-debug,-z,defs,-z,max-page-size=16384 \
        -llog -landroid -ldl -lm -o "$dest/libseikai_stream.so"
}
build_jni aarch64 arm64-v8a
if [ "${UNIVERSAL:-0}" = 1 ]; then build_jni x86_64 x86_64; fi
