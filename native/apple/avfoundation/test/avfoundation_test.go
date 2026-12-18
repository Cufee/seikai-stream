//go:build darwin && seikai_avfoundation

// From native/ on macOS 13+, with ffmpeg (libx264) and Swift 6 on PATH:
//
//	cargo build --release
//	go test -count=1 -v -tags seikai_avfoundation ./apple/avfoundation/test
//
// With a packaged XCFramework, set SEIKAI_IOS_SIMULATOR or
// SEIKAI_TVOS_SIMULATOR to the UDID of a booted ARM64 simulator
// running iOS or tvOS 17+ to exercise that platform's packaged slice.
package avfoundation

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Cufee/seikai-stream/testdata/peers"
)

func TestAVFoundation(t *testing.T) {
	dir := t.TempDir()
	smoke := filepath.Join(dir, "smoke")
	archive := os.Getenv("CARGO_TARGET_DIR")
	if archive == "" {
		archive = "target"
	}
	headers := "include"
	lib := filepath.Join(archive, "release", "libseikai_stream.a")
	args := []string{"-swift-version", "6", "-O"}
	run := []string{smoke}
	simulator, platform, sdkName := os.Getenv("SEIKAI_TVOS_SIMULATOR"), "tvos", "appletvsimulator"
	if iphone := os.Getenv("SEIKAI_IOS_SIMULATOR"); iphone != "" {
		if simulator != "" {
			t.Fatal("choose one simulator per test run")
		}
		simulator, platform, sdkName = iphone, "ios", "iphonesimulator"
	}
	if simulator != "" {
		sdk, err := exec.CommandContext(t.Context(), "xcrun", "--sdk", sdkName, "--show-sdk-path").Output()
		if err != nil {
			t.Fatal(err)
		}
		args = append(args, "-sdk", strings.TrimSpace(string(sdk)), "-target", "arm64-apple-"+platform+"17.0-simulator")
		const framework = "dist/CSeikaiStream.xcframework"
		slice := filepath.Join(framework, platform+"-arm64-simulator")
		if _, err := os.Stat(filepath.Join("../../..", slice)); os.IsNotExist(err) {
			slice = filepath.Join(framework, platform+"-arm64_x86_64-simulator")
		}
		headers, lib = filepath.Join(slice, "Headers"), filepath.Join(slice, "libseikai_stream.a")
		run = []string{"xcrun", "simctl", "spawn", simulator, smoke}
	}
	args = append(args, "-I", headers, "apple/SeikaiStream.swift", "apple/avfoundation/SeikaiAVAsset.swift",
		"apple/avfoundation/test/Smoke.swift", lib, "-o", smoke)
	build := exec.CommandContext(t.Context(), "swiftc", args...)
	build.Dir = "../../.."
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, output)
	}

	for _, ext := range []string{"mp4", "mov"} {
		t.Run(ext, func(t *testing.T) {
			clip := filepath.Join(t.TempDir(), "clip."+ext)
			// Leave the movie metadata at EOF to exercise nonsequential reads.
			generate := exec.CommandContext(t.Context(), "ffmpeg", "-loglevel", "error", "-f", "lavfi",
				"-i", "testsrc2=size=320x180:rate=24:duration=18", "-c:v", "libx264", "-threads", "1",
				"-preset", "ultrafast", "-g", "24", clip)
			if output, err := generate.CombinedOutput(); err != nil {
				t.Fatalf("%v\n%s", err, output)
			}
			spec := peers.Spec(t, clip, 64<<10)
			seed := peers.Seed(t, clip, spec, 512<<10)
			torrent := clip + ".torrent"
			if err := os.WriteFile(torrent, append(append([]byte("d4:info"), spec.InfoBytes...), 'e'), 0600); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			output, err := exec.CommandContext(ctx, run[0], append(run[1:], torrent, seed)...).CombinedOutput()
			if err != nil {
				t.Fatalf("%v\n%s", err, output)
			}
			t.Logf("%s", output)
		})
	}
}
