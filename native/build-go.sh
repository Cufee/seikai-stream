#!/bin/sh
# Build the host archive, or pass a Rust target for cross-compilation.
# Install the rustup llvm-tools-preview component or provide llvm-objcopy.
# Cross-compile for Linux ARM64 from the repository root:
#   ./native/build-go.sh aarch64-unknown-linux-gnu
#   CGO_ENABLED=1 GOOS=linux GOARCH=arm64 CC='zig cc -target aarch64-linux-gnu' \
#     go test -c -tags seikai_native -ldflags=-extldflags=-lunwind .
set -eu
cd "$(dirname "$0")"
host=$(rustc -vV | awk '/^host:/ {print $2}')
target=${1:-$host}
case "$target" in
    aarch64-apple-darwin) platform=darwin_arm64 ;;
    x86_64-apple-darwin) platform=darwin_amd64 ;;
    aarch64-unknown-linux-gnu) platform=linux_arm64 ;;
    x86_64-unknown-linux-gnu) platform=linux_amd64 ;;
    *) echo "Unsupported Go target $target" >&2; exit 1 ;;
esac
if [ "$target" = "$host" ]; then
    cargo build --locked --release --lib --target-dir target
    release=target/release
else
    cargo build --locked --release --lib --target-dir target --target "$target"
    release=target/$target/release
fi
copy=$(rustc --print sysroot)/lib/rustlib/$host/bin/rust-objcopy
if ! test -x "$copy"; then copy=llvm-objcopy; fi
mkdir -p "target/go/$platform"
# Rust's precompiled std can include LLVM bitcode alongside machine code.
# Go checks the contents of every object passed through cgo. Ship only the
# native code, preserving symbols, unwind tables and Go's linker checks.
case "$target" in
    *-apple-darwin) set -- --remove-section=__LLVM,__bitcode --remove-section=__LLVM,__cmdline ;;
    *-linux-*) set -- --remove-section=.llvmbc --remove-section=.llvmcmd ;;
esac
"$copy" "$@" "$release/libseikai_stream.a" "target/go/$platform/libseikai_stream.a"
