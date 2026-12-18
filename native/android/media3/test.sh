#!/bin/sh
# Host smoke with JDK 21 after cargo build. Downloads ~102 MiB to a temporary directory.
# Pass an alternate host static archive as the first argument.
# Set PACKAGE_MEDIA3=1 after building the JNI libraries to package
# and exercise the combined AAR against the same pinned dependencies.
set -eu
here=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
archive=${1:-$here/../../target/debug/libseikai_stream.a}
test -f "$archive" || { echo "Missing $archive" >&2; exit 1; }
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

google=https://dl.google.com/dl/android/maven2/androidx
central=https://repo.maven.apache.org/maven2
fetch() {
    curl -fsSL --retry 2 "$1" -o "$tmp/$2"
    (cd "$tmp" && echo "$3  $2" | shasum -a 256 -c -)
    case "$2" in
        *.aar) unzip -p "$tmp/$2" classes.jar > "$tmp/${2%.aar}.jar" ;;
    esac
}
fetch "$google/media3/media3-common/1.11.1/media3-common-1.11.1.aar" common.aar \
    50813cf219c7c93ed8a32a750891ca6d1280729ecf7a90c49567adacd67ef31b
fetch "$google/media3/media3-datasource/1.11.1/media3-datasource-1.11.1.aar" datasource.aar \
    490fd23c7562a6a1183d63bf854b291ae3a77dce5a151450aa1937148c80c60b
fetch "$google/annotation/annotation-experimental/1.3.1/annotation-experimental-1.3.1.aar" annotations.aar \
    e4d49dc3880b7b7437ea54ce71461e02897faa4e1ecc53e63ecadb1a14c20c9c
fetch "$central/com/google/guava/guava/33.3.1-android/guava-33.3.1-android.jar" guava.jar \
    2c3e41d1b380f2044d257947a3aa82dabf3ae4b978622745254aa18b6cf89ab0
fetch "$central/org/jetbrains/kotlin/kotlin-stdlib/1.9.24/kotlin-stdlib-1.9.24.jar" kotlin.jar \
    858b902696da9cf585ab9d98ffc1c2712269828354dfe9107e3711b084a36468
fetch "$central/com/google/errorprone/error_prone_annotations/2.36.0/error_prone_annotations-2.36.0.jar" errorprone.jar \
    77440e270b0bc9a249903c5a076c36a722c4886ca4f42675f2903a1c53ed61a5
fetch "$central/org/robolectric/android-all/8.0.0_r4-robolectric-r1/android-all-8.0.0_r4-robolectric-r1.jar" android.jar \
    3707dc100381e3bbcc57b85255fd313ae20875fc65cf3130c47e86f044ad77f0

"$JAVA_HOME/bin/javac" -encoding UTF-8 --release 8 -Xlint:all,-options -Werror \
    -h "$tmp" -cp "$tmp/*" -d "$tmp" "$here/../src/main/java/dev/seikai/stream/Swarm.java" \
    "$here/src/main/java/dev/seikai/stream/SwarmDataSource.java" \
    "$here/src/test/java/dev/seikai/stream/Media3Smoke.java"
cc -std=c11 -Wall -Wextra -Werror -fPIC -I"$here/../../include" \
    -I"$JAVA_HOME/include" -I"$JAVA_HOME/include/$platform" \
    -include "$tmp/dev_seikai_stream_Swarm.h" "$here/../seikai_jni.c" "$archive" "$@"

# android-all's Build queries device properties via Android-only natives. Supply
# a host identity at runtime, after compiling against the unmodified API 26 jar.
cat > "$tmp/Build.java" <<'JAVA'
package android.os;
public final class Build {
    public static final String DEVICE = "host", MANUFACTURER = "host", MODEL = "host";
    public static final class VERSION { public static final int SDK_INT = 26; }
}
JAVA
"$JAVA_HOME/bin/javac" -d "$tmp" "$tmp/Build.java"
classpath="$tmp:$tmp/*"
if [ "${PACKAGE_MEDIA3:-0}" = 1 ]; then
    MEDIA3_CLASSPATH="$tmp/*" "$here/../package.sh"
    unzip -p "$here/../../dist/SeikaiStream-media3.aar" classes.jar > "$tmp/packaged.jar"
    classpath="$tmp/packaged.jar:$classpath"
fi
"$JAVA_HOME/bin/java" -Xcheck:jni -Djava.library.path="$tmp" -cp "$classpath" dev.seikai.stream.Media3Smoke
