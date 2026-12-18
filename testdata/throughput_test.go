//go:build cgo && seikai_native && seikai_compare

package playback

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Cufee/seikai-stream"
	"github.com/Cufee/seikai-stream/native"
	"github.com/Cufee/seikai-stream/testdata/peers"
)

// PLAYBACK_TRANSFER=1 go test -tags seikai_native,seikai_compare -run TestNativeThroughput -v -count=3 ./testdata
// Keep this separate from frame timing. A 16 MiB/s seed and 2 MiB pieces
// expose pipeline bubbles that the lower-bitrate decoder fixture can hide.
// Compare both engines with plaintext TCP and cold in-memory storage.
func TestNativeThroughput(t *testing.T) {
	if os.Getenv("PLAYBACK_TRANSFER") != "1" {
		t.Skip("set PLAYBACK_TRANSFER=1 for sustained HTTP range measurements")
	}
	const mib = 1 << 20
	file := filepath.Join(t.TempDir(), "transfer.mkv")
	data := make([]byte, 40*mib)
	for off := 0; off < len(data); off += 16 << 10 {
		binary.LittleEndian.PutUint64(data[off:], uint64(off))
	}
	want := sha256.Sum256(data[:32*mib])
	if err := os.WriteFile(file, data, 0600); err != nil {
		t.Fatal(err)
	}
	for _, rtt := range []time.Duration{80 * time.Millisecond, 160 * time.Millisecond} {
		for _, backend := range []string{"go-ram", "native"} {
			t.Run(fmt.Sprintf("%v/%s", rtt, backend), func(t *testing.T) {
				spec := peers.PrivateSpec(t, file, 2*mib)
				peer := peers.Delay(t, peers.Seed(t, file, spec, 16*mib), rtt)
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				var session *stream.Session
				var err error
				if backend == "go-ram" {
					engine := stream.New(peers.MemoryClient(t, t.TempDir()), 0)
					spec.PeerAddrs = []string{peer}
					session, err = engine.Open(ctx, stream.Source{Spec: spec})
				} else {
					pool, openErr := native.OpenHash(spec.InfoHash, spec.InfoBytes, native.Config{})
					if openErr != nil {
						t.Fatal(openErr)
					}
					defer pool.Close()
					if err := pool.AddPeer(netip.MustParseAddrPort(peer)); err != nil {
						t.Fatal(err)
					}
					session, err = stream.NewNativeSession(ctx, pool, 0, 0)
				}
				if err != nil {
					t.Fatal(err)
				}
				defer session.Close()
				server := httptest.NewServer(session)
				defer server.Close()
				req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL, nil)
				if err != nil {
					t.Fatal(err)
				}
				req.Header.Set("Range", fmt.Sprintf("bytes=0-%d", 32*mib-1))
				start := time.Now()
				resp, err := server.Client().Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer resp.Body.Close()
				if resp.StatusCode != http.StatusPartialContent || resp.ContentLength != 32*mib {
					t.Fatalf("unexpected response %d length %d", resp.StatusCode, resp.ContentLength)
				}
				digest := sha256.New()
				read := func(n int64) time.Time {
					t.Helper()
					if _, err := io.CopyN(digest, resp.Body, n*mib); err != nil {
						t.Fatal(err)
					}
					return time.Now()
				}
				first, steady, end := read(1), read(7), read(24)
				if !bytes.Equal(digest.Sum(nil), want[:]) {
					t.Fatal("32 MiB range digest mismatch")
				}
				t.Logf("first_mib_ms=%d steady_mib_s=%.2f elapsed_ms=%d",
					first.Sub(start).Milliseconds(), 24/end.Sub(steady).Seconds(), end.Sub(start).Milliseconds())
			})
		}
	}
}
