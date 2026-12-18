//go:build seikai_native && cgo && seikai_compare

package playback

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/netip"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Measure the librqbit FileStream HTTP API from torrent addition onward.
// Process and session initialization happen before timing starts.
func decodeRQBit(ctx context.Context, t *testing.T, info []byte, seed string, want []string, warm bool) {
	t.Helper()
	file := filepath.Join(t.TempDir(), "clip.torrent")
	meta := append([]byte("d4:info"), info...)
	if err := os.WriteFile(file, append(meta, 'e'), 0600); err != nil {
		t.Fatal(err)
	}
	args := []string{file, seed, t.TempDir()}
	if warm {
		args = append(args, "warm")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Getenv("RQBIT_BIN"), args...)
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
	defer func() {
		in.Close()
		cancel()
		if cmd.ProcessState == nil {
			_ = cmd.Wait()
		}
	}()
	reader := bufio.NewScanner(out)
	line := func() string {
		t.Helper()
		if !reader.Scan() {
			t.Fatalf("rqbit helper stopped unexpectedly (%v, %v)", reader.Err(), ctx.Err())
		}
		return reader.Text()
	}
	if s := line(); s != "READY" {
		t.Fatalf("unexpected rqbit banner %q", s)
	}
	start := time.Now()
	if _, err := io.WriteString(in, "GO\n"); err != nil {
		t.Fatal(err)
	}
	raw, ok := strings.CutPrefix(line(), "URL ")
	u, err := url.Parse(raw)
	if !ok || err != nil || u.Scheme != "http" || u.User != nil {
		t.Fatal("invalid stream URL")
	}
	addr, err := netip.ParseAddrPort(u.Host)
	if err != nil || !addr.Addr().IsLoopback() {
		t.Fatal("rqbit must be on loopback")
	}
	decode(ctx, t, raw, want, start, nil, false)
	if _, err := io.WriteString(in, "STOP\n"); err != nil {
		t.Fatal(err)
	}
	var received uint64
	if _, err := fmt.Sscanf(line(), "BYTES %d", &received); err != nil || received == 0 {
		t.Fatal("missing rqbit transfer counter")
	}
	if err := cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	t.Logf("%s received_bytes=%d", t.Name(), received)
}
