# From the module root, run make -C native <target>.
# Install the matching Rust targets with rustup target add. The Go archive
# also needs llvm-tools-preview or llvm-objcopy. No player SDK is needed
# to run the core and Go tests.
.PHONY: check check-vpn go index apple android android-media3

check: go
	cargo fmt --check
	cargo clippy --locked --all-features --all-targets -- -D warnings
	cargo test --locked --all-features
	$(CC) -Wall -Wextra -Werror -std=c11 -Iinclude tests/abi.c target/release/libseikai_stream.a -ldl -lm -lpthread -o target/test-abi
	target/test-abi
	cd .. && go vet -mod=readonly -tags seikai_native ./...
	# Rust-only changes do not invalidate Go's cached test results.
	cd .. && go test -race -mod=readonly -tags seikai_native -count=1 ./...
	cd .. && go test -mod=readonly -tags seikai_native,seikai_compare -count=1 ./testdata

# Two ephemeral WireGuard devices, tracker discovery and a route change.
# Kept in a separate module so hosts need no VPN dependencies or credentials.
check-vpn: go
	cd ../testdata/wireguard && go test -race -mod=readonly -tags seikai_native -count=1 .

go:
	./build-go.sh

index:
	cargo build --release --locked --bin seikai-index

# UNIVERSAL=1 adds Intel Macs, x86_64 simulators and Android emulators.
UNIVERSAL ?= 0
export UNIVERSAL
APPLE_TARGETS = aarch64-apple-darwin aarch64-apple-ios aarch64-apple-ios-sim
TVOS_TARGETS = aarch64-apple-tvos aarch64-apple-tvos-sim
ANDROID_TARGETS = aarch64-linux-android
ifeq ($(UNIVERSAL),1)
APPLE_TARGETS += x86_64-apple-darwin x86_64-apple-ios
TVOS_TARGETS += x86_64-apple-tvos
ANDROID_TARGETS += x86_64-linux-android
endif

# tvOS requires nightly with the rust-src component.
apple: export MACOSX_DEPLOYMENT_TARGET ?= 11.0
apple: export IPHONEOS_DEPLOYMENT_TARGET ?= 15.0
apple: export TVOS_DEPLOYMENT_TARGET ?= 15.0
TVOS ?= 0
apple:
	cargo build --release --locked --lib --target-dir target $(addprefix --target ,$(APPLE_TARGETS))
ifeq ($(TVOS),1)
	cargo +nightly build --release --locked --lib -Z build-std=std,panic_unwind --target-dir target $(addprefix --target ,$(TVOS_TARGETS))
endif
	TVOS=$(TVOS) ./apple/package.sh target

# The core AAR requires the Android NDK and JDK 21.
android:
	cargo build --release --locked --lib --target-dir target $(addprefix --target ,$(ANDROID_TARGETS))
	./android/build.sh
	./android/package.sh

# Alternative combined AAR. The host smoke uses checksum-pinned Media3
# dependencies downloaded to a temporary directory.
android-media3: android
	cargo build --release --locked --lib --target-dir target
	PACKAGE_MEDIA3=1 ./android/media3/test.sh target/release/libseikai_stream.a
