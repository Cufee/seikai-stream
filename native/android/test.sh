#!/bin/sh
# Host JNI smoke test after cargo build. Optionally pass another host static archive.
set -eu
here=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
archive=${1:-$here/../target/debug/libseikai_stream.a}
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
case "$(uname -s)" in
    Darwin)
        JAVA_HOME=${JAVA_HOME:-$(/usr/libexec/java_home)}
        platform=darwin
        set -- -dynamiclib -o "$tmp/libseikai_stream.dylib"
        ;;
    Linux)
        : "${JAVA_HOME:?Set JAVA_HOME to a JDK installation}"
        platform=linux
        set -- -shared -o "$tmp/libseikai_stream.so" -lpthread -ldl -lm
        ;;
    *) echo "Test on macOS or Linux" >&2; exit 1 ;;
esac
"$JAVA_HOME/bin/javac" -encoding UTF-8 --release 8 -Xlint:all,-options -Werror \
    -h "$tmp" -d "$tmp" "$here/src/main/java/dev/seikai/stream/Swarm.java" \
    "$here/src/test/java/dev/seikai/stream/Smoke.java"
cc -std=c11 -Wall -Wextra -Werror -fPIC -I"$here/../include" \
    -I"$JAVA_HOME/include" -I"$JAVA_HOME/include/$platform" \
    -include "$tmp/dev_seikai_stream_Swarm.h" "$here/seikai_jni.c" "$archive" "$@"
"$JAVA_HOME/bin/java" -Xcheck:jni -Djava.library.path="$tmp" -cp "$tmp" dev.seikai.stream.Smoke
