//go:build seikai_native && cgo

package peers

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	_ "embed"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
)

//go:embed fixture_seed.py
var seedProgram string

// HybridSeed runs a single isolated libtorrent seeder on loopback. All
// inbound wire bytes, including BEP 52 messages, share one bandwidth cap.
// The fixture is generated locally, so the test knows the true info digest.
func HybridSeed(t *testing.T, python, file string, pieceKiB, rateKiB int, rtt time.Duration) (string, *torrent.TorrentSpec, []byte, [32]byte) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "fixture.torrent")
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, python, "-c", seedProgram, file, strconv.Itoa(pieceKiB<<10), path)
	cmd.Stderr = os.Stderr
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		in.Close()
		if err := cmd.Wait(); err != nil {
			t.Errorf("libtorrent seed: %v", err)
		}
	})
	address, err := bufio.NewReader(out).ReadString('\n')
	if err != nil {
		t.Fatal("libtorrent seed failed to start", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	mi, err := metainfo.Load(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	seed := shape(t, strings.TrimSpace(address), rtt, rateKiB<<10)
	return seed, torrent.TorrentSpecFromMetaInfo(mi), raw, sha256.Sum256(mi.InfoBytes)
}
