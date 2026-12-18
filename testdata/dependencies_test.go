//go:build seikai_native && cgo

package playback

import (
	"os/exec"
	"slices"
	"strings"
	"testing"
)

// Exclude the Go seed used by the test fixtures from the dependency check.
func TestNativeDependencies(t *testing.T) {
	cmd := exec.CommandContext(t.Context(), "go", "list", "-mod=readonly", "-tags=seikai_native", "-deps", "..", "../native/...")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go list failed: %v\n%s", err, out)
	}
	deps := strings.Fields(string(out))
	if !slices.Contains(deps, "github.com/Cufee/seikai-stream/native") {
		t.Fatal("native engine missing from tagged build")
	}
	if slices.Contains(deps, "github.com/anacrolix/torrent") {
		t.Fatal("native build imports the Go torrent engine")
	}
}
