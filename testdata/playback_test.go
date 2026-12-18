//go:build !seikai_native || !cgo || seikai_compare

package playback

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Cufee/seikai-stream"
	"github.com/Cufee/seikai-stream/testdata/peers"
	"github.com/anacrolix/torrent"
)

type measured struct {
	http.ResponseWriter
	start time.Time
	first *atomic.Int64
}

func (w measured) Write(b []byte) (int, error) {
	n, err := w.ResponseWriter.Write(b)
	if n > 0 {
		w.first.CompareAndSwap(0, time.Since(w.start).Microseconds())
	}
	return n, err
}
func (w measured) Unwrap() http.ResponseWriter { return w.ResponseWriter }

type demandState func(offset int) (active, retired bool)

func torrentDemand(tor *torrent.Torrent) demandState {
	return func(offset int) (bool, bool) {
		priority := tor.Piece(offset / int(tor.Info().PieceLength)).State().Priority
		return priority == torrent.PiecePriorityNow, priority == torrent.PiecePriorityNone
	}
}

// Abandon two mid-file reads 100 ms apart, then let the decoder jump back
// to zero. Neither speculative range can be mistaken for a decoded frame.
func scrub(ctx context.Context, t *testing.T, srv *httptest.Server, demand demandState) {
	t.Helper()
	for _, offset := range []int{11 << 20, 6 << 20} {
		deadline, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		req, err := http.NewRequestWithContext(deadline, "GET", srv.URL, nil)
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-", offset))
		result := make(chan error, 1)
		go func() {
			resp, err := srv.Client().Do(req)
			if err == nil {
				_, err = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
			}
			result <- err
		}()
		requested, _ := demand(offset)
		for !requested && deadline.Err() == nil {
			time.Sleep(time.Millisecond)
			requested, _ = demand(offset)
		}
		err = <-result
		cancel()
		if !requested || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("scrub at %d: requested=%t, err=%v", offset, requested, err)
		}
		until := time.Now().Add(time.Second)
		for _, retired := demand(offset); !retired; _, retired = demand(offset) {
			if time.Now().After(until) {
				t.Fatalf("abandoned demand at %d still active", offset)
			}
			time.Sleep(time.Millisecond)
		}
	}
}

func enterFixture(t *testing.T) {
	t.Helper()
	dir := os.Getenv("PLAYBACK_DIR")
	if dir == "" {
		t.Skip("run sh testdata/playback.sh to generate the media and decoder")
	}
	t.Chdir(dir)
}

func TestPlayback(t *testing.T) {
	enterFixture(t)
	for _, ext := range []string{"mp4", "mkv"} {
		file, err := filepath.Abs("clip." + ext)
		if err != nil {
			t.Fatal(err)
		}
		ref, err := exec.Command("./player", file).Output()
		if err != nil {
			t.Fatal(err)
		}
		want := strings.Split(strings.TrimSpace(string(ref)), "\n")
		for _, rate := range []int{2048, 256, 144} {
			arms := []string{"cold"}
			if rate == 256 && ext == "mp4" {
				arms = append(arms, "scrub")
			}
			for _, name := range arms {
				t.Run(fmt.Sprintf("%s/%d/%s", ext, rate, name), func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), 150*time.Second)
					defer cancel()
					spec := peers.Spec(t, file, 128<<10)
					spec.PeerAddrs = []string{peers.Seed(t, file, spec, rate<<10)}
					c := peers.Client(t, t.TempDir(), false, 0)
					start := time.Now()
					s, err := stream.New(c, 0).Prepare(ctx, []stream.Source{{Spec: spec}})
					if err != nil {
						t.Fatal(err)
					}
					defer s.Close()
					var first atomic.Int64
					srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { s.ServeHTTP(measured{w, start, &first}, r) }))
					defer srv.Close()
					if name == "scrub" {
						scrub(ctx, t, srv, torrentDemand(c.Torrents()[0]))
					}
					decode(ctx, t, srv.URL, want, start, &first, name == "scrub")
				})
			}
		}
	}
}

// Compare every decoded timestamp and visible-pixel checksum to local playback.
func decode(parent context.Context, t *testing.T, url string, want []string, start time.Time, first *atomic.Int64, scrubbed bool) {
	t.Helper()
	frames := 6 * 24
	if os.Getenv("PLAYBACK_MINUTE") != "" {
		frames = 60 * 24
	}
	if len(want) != frames+3+1+1+24 || want[frames] != "seek" {
		t.Fatal("unexpected reference trace")
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	jump := time.Now()
	cmd := exec.CommandContext(ctx, "./player", url)
	cmd.Stderr = os.Stderr
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	var frame, chunk, earliest time.Duration
	var seeks []int64
	var seek time.Time
	scan := bufio.NewScanner(pipe)
	line := 0
	for scan.Scan() {
		now := time.Now()
		if line >= len(want) || scan.Text() != want[line] {
			t.Errorf("frame mismatch at %d: %s", line, scan.Text())
			cancel()
			break
		}
		line++
		if scan.Text() == "seek" {
			seek = now
			continue
		}
		if !seek.IsZero() {
			seeks = append(seeks, now.Sub(seek).Milliseconds())
			seek = time.Time{}
		}
		elapsed := now.Sub(start)
		if line == 1 {
			frame = elapsed
		}
		if line == 24 {
			chunk = elapsed
		}
		// For the uninterrupted first pass, playback starting at S avoids
		// stalls iff every frame arrives by S + its presentation timestamp.
		// This is a hindsight bound, not a prediction of future throughput.
		if line <= frames {
			earliest = max(earliest, elapsed-time.Duration(line-1)*time.Second/24)
		}
	}
	if err := scan.Err(); err != nil {
		t.Error(err)
		cancel()
	}
	if err := cmd.Wait(); err != nil || line != len(want) {
		t.Fatalf("player: %v, lines=%d, elapsed=%s, first frame=%s, completed seeks (ms)=%v",
			err, line, time.Since(start).Round(time.Millisecond), frame.Round(time.Millisecond), seeks)
	}
	if scrubbed {
		t.Logf("%s final_jump_frame_ms=%d final_jump_second_ms=%d", t.Name(), (frame - jump.Sub(start)).Milliseconds(), (chunk - jump.Sub(start)).Milliseconds())
		return
	}
	// A separately hosted engine is timed at the decoder only.
	write := int64(-1)
	if first != nil {
		write = first.Load() / 1000
	}
	stall := max(0, earliest-chunk) // Start with one second ready.
	t.Logf("%s server_write_ms=%d frame_ms=%d second_ms=%d modeled_stall_ms=%d seeks_ms=%v elapsed_ms=%d earliest_stall_free_ms=%d", t.Name(), write, frame.Milliseconds(), chunk.Milliseconds(), stall.Milliseconds(), seeks, time.Since(start).Milliseconds(), earliest.Milliseconds())
}
