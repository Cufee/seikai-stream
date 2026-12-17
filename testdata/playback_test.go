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

// Abandon two mid-file reads 100 ms apart, then let the decoder jump back
// to zero. Neither speculative range can be mistaken for a decoded frame.
func scrub(ctx context.Context, t *testing.T, srv *httptest.Server, tor *torrent.Torrent) {
	for _, offset := range []int{11 << 20, 6 << 20} {
		piece := tor.Piece(offset / int(tor.Info().PieceLength))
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
		for piece.State().Priority != torrent.PiecePriorityNow && deadline.Err() == nil {
			time.Sleep(time.Millisecond)
		}
		requested := piece.State().Priority == torrent.PiecePriorityNow
		err = <-result
		cancel()
		if !requested || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("scrub at %d: requested=%t, err=%v", offset, requested, err)
		}
		until := time.Now().Add(time.Second)
		for piece.State().Priority != torrent.PiecePriorityNone {
			if time.Now().After(until) {
				t.Fatalf("abandoned demand at %d still active", offset)
			}
			time.Sleep(time.Millisecond)
		}
	}
}

func TestPlayback(t *testing.T) {
	t.Chdir(os.Getenv("PLAYBACK_DIR"))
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
					c := peers.Client(t, t.TempDir(), false, true, 0)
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
						scrub(ctx, t, srv, c.Torrents()[0])
					}
					jump := time.Now()
					cmd := exec.CommandContext(ctx, "./player", srv.URL)
					cmd.Stderr = os.Stderr
					pipe, err := cmd.StdoutPipe()
					if err != nil {
						t.Fatal(err)
					}
					if err = cmd.Start(); err != nil {
						t.Fatal(err)
					}
					var frame, chunk, stall time.Duration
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
						// Once a second is ready, each subsequent frame has its PTS to arrive.
						if line > 24 && line <= 144 {
							stall = max(stall, elapsed-chunk-time.Duration(line-1)*time.Second/24)
						}
					}
					if err := scan.Err(); err != nil {
						t.Error(err)
						cancel()
					}
					if err := cmd.Wait(); err != nil || line != 173 {
						t.Fatalf("player: %v, lines=%d", err, line)
					}
					if name == "scrub" {
						t.Logf("%s final_jump_frame_ms=%d final_jump_second_ms=%d", t.Name(), (frame - jump.Sub(start)).Milliseconds(), (chunk - jump.Sub(start)).Milliseconds())
						return
					}
					t.Logf("%s server_write_ms=%d frame_ms=%d second_ms=%d modeled_stall_ms=%d seeks_ms=%v", t.Name(), first.Load()/1000, frame.Milliseconds(), chunk.Milliseconds(), stall.Milliseconds(), seeks)
				})
			}
		}
	}
}
