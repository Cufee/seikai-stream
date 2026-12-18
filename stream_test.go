package stream_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/Cufee/seikai-stream"
	"github.com/Cufee/seikai-stream/testdata/peers"
	"github.com/anacrolix/torrent"
)

func batch(t *testing.T) (string, stream.Source, []byte) {
	dir := filepath.Join(t.TempDir(), "batch")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, (1<<20)+391)
	for i := range data {
		data[i] = byte(i*37 + i/523)
	}
	for name, b := range map[string][]byte{"a": bytes.Repeat([]byte{71}, 713), "b.MKV": data, "c": bytes.Repeat([]byte{21}, 4096)} {
		if err := os.WriteFile(filepath.Join(dir, name), b, 0600); err != nil {
			t.Fatal(err)
		}
	}
	return dir, stream.Source{Spec: peers.Spec(t, dir, 64<<10), Index: 1}, data
}

func request(ctx context.Context, s *stream.Session, method, span string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	r := httptest.NewRequestWithContext(ctx, method, "/media", nil)
	if span != "" {
		r.Header.Set("Range", span)
	}
	s.ServeHTTP(w, r)
	return w
}

func TestMagnetBatchRangesAndAdoption(t *testing.T) {
	dir, src, data := batch(t)
	seed := peers.Seed(t, dir, src.Spec, 0)
	magnet, err := torrent.TorrentSpecFromMagnetUri("magnet:?xt=urn:btih:" + src.Spec.InfoHash.HexString())
	if err != nil {
		t.Fatal(err)
	}
	magnet.PeerAddrs = []string{seed}
	c := peers.Client(t, t.TempDir(), false, true, 0)
	e := stream.New(c, 2*time.Second)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s, err := e.Open(ctx, stream.Source{Spec: magnet, Index: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	n := len(data)
	if s.File() != (stream.File{InfoHash: src.Spec.InfoHash.HexString(), Index: 1, Length: int64(n), MediaType: "video/x-matroska"}) {
		t.Fatal(s.File())
	}
	w := request(ctx, s, "HEAD", "bytes=3-")
	if w.Code != 200 || w.Body.Len() != 0 || w.Header().Get("Content-Length") != strconv.Itoa(n) {
		t.Fatal(w)
	}
	for _, span := range []string{"bytes=-0", "bytes=8-7", "bytes=1-3,4-6", fmt.Sprintf("bytes=%d-", n)} {
		w := request(ctx, s, "GET", span)
		if w.Code != 416 || w.Header().Get("Content-Range") != fmt.Sprintf("bytes */%d", n) {
			t.Fatal(span, w)
		}
	}
	if c.Torrents()[0].BytesCompleted() != 0 {
		t.Fatal("metadata probes requested media")
	}
	w = request(ctx, s, "GET", "bytes=-65536")
	if w.Code != 206 || !bytes.Equal(w.Body.Bytes(), data[n-65536:]) || w.Header().Get("Content-Range") != fmt.Sprintf("bytes %d-%d/%d", n-65536, n-1, n) || s.Buffered(0) != 0 || s.Buffered(int64(n)-65536) != 65536 {
		t.Fatal("suffix read crossed file boundary or fetched the head")
	}
	play, err := e.Prepare(ctx, []stream.Source{{Spec: src.Spec, Index: 99}, src})
	if err != nil {
		t.Fatal(err)
	}
	defer play.Close()
	s.Close()
	if play.File() != s.File() || play.Buffered(0) < 128<<10 || play.Buffered(0) >= 512<<10 {
		t.Fatal("wrong representation or noncontiguous buffer", play.Buffered(0))
	}
	if err := play.Warm(ctx, 512<<10); err != nil || play.Buffered(512<<10) < 128<<10 || play.Buffered(320<<10) != 0 {
		t.Fatal("resume failed or filled unrelated gap", err)
	}
	for _, tc := range []struct {
		span             string
		start, end, code int
	}{
		{"bytes=64820-64829", 64820, 64830, 206}, {"bytes=788123-", 788123, n, 206}, {"bytes=1000000-9999999", 1000000, n, 206}, {"", 0, n, 200},
	} {
		w := request(ctx, play, "GET", tc.span)
		if w.Code != tc.code || !bytes.Equal(w.Body.Bytes(), data[tc.start:tc.end]) {
			t.Fatal(tc.span, w.Code, w.Body.Len())
		}
	}
}

func TestCancelOnlyAbandonedDemand(t *testing.T) {
	_, src, _ := batch(t)
	c := peers.Client(t, t.TempDir(), false, true, 0)
	s, err := stream.New(c, 0).Open(t.Context(), src)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	tor := c.Torrents()[0]
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	a, b := make(chan int, 1), make(chan int, 1)
	go func() { a <- request(ctx, s, "GET", "bytes=0-135000").Code }()
	go func() { b <- request(t.Context(), s, "GET", "bytes=131072-131073").Code }()
	deadline := time.Now().Add(2 * time.Second)
	for tor.Piece(0).State().Priority != torrent.PiecePriorityNow || tor.Piece(2).State().Priority != torrent.PiecePriorityNow {
		if time.Now().After(deadline) {
			t.Fatal("concurrent reads did not get independent priorities")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	if <-a != 503 || tor.Piece(0).State().Priority != torrent.PiecePriorityNone || tor.Piece(2).State().Priority != torrent.PiecePriorityNow {
		t.Fatal("cancel affected wrong range")
	}
	s.Close()
	s.Close()
	if <-b != 503 || len(c.Torrents()) != 0 || request(t.Context(), s, "HEAD", "").Code != 503 {
		t.Fatal("close leaked demand")
	}
}

type pausedResponse struct {
	*httptest.ResponseRecorder
	pause func()
}

func (w pausedResponse) Write(p []byte) (int, error) {
	w.pause()
	return w.ResponseRecorder.Write(p)
}

func TestPlaybackReadAheadFollowsLatestAuthorizedRange(t *testing.T) {
	dir, src, _ := batch(t)
	c := peers.Client(t, t.TempDir(), false, true, 0)
	s, err := stream.New(c, 0).Open(t.Context(), src)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	tor := c.Torrents()[0]
	// With the seed gone, each speculative read stays observable at the first
	// hole. The nonaligned batch prefix makes these pieces 3 and 11.
	t.Run("seed two positions", func(t *testing.T) {
		addr := peers.Seed(t, dir, src.Spec, 0)
		tor.AddPeers([]torrent.PeerInfo{{Addr: torrent.StringAddr(addr), Trusted: true}})
		if err := s.Warm(t.Context(), 512<<10); err != nil {
			t.Fatal(err)
		}
	})
	lease, revoke := context.WithCancel(t.Context())
	defer revoke()
	get := func(ctx context.Context, w http.ResponseWriter, start int) {
		ctx, finish := context.WithCancel(ctx)
		defer finish() // net/http cancels even successful requests on return.
		r := httptest.NewRequestWithContext(ctx, "GET", "/media", nil)
		r.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, start+(64<<10)-1))
		s.ServePlayback(lease, w, r)
	}
	wait := func(piece int, want torrent.PiecePriority) {
		t.Helper()
		until := time.Now().Add(2 * time.Second)
		for tor.Piece(piece).State().Priority != want {
			if time.Now().After(until) {
				t.Fatalf("piece %d: got %v, want %v", piece, tor.Piece(piece).State(), want)
			}
			time.Sleep(time.Millisecond)
		}
	}
	get(t.Context(), httptest.NewRecorder(), 0)
	started, resume, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	defer unblock()
	w := pausedResponse{httptest.NewRecorder(), sync.OnceFunc(func() { close(started); <-resume })}
	go func() {
		defer close(done)
		get(t.Context(), w, 64<<10)
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("second response did not reach writer")
	}
	get(t.Context(), httptest.NewRecorder(), 512<<10)
	unblock()
	<-done
	get(t.Context(), httptest.NewRecorder(), 576<<10)
	wait(11, torrent.PiecePriorityNow)
	if tor.Piece(3).State().Priority != torrent.PiecePriorityNone {
		t.Fatal("superseded response rearmed old position")
	}
	get(t.Context(), httptest.NewRecorder(), 0)
	wait(11, torrent.PiecePriorityNone)
	ctx, expire := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer expire()
	get(ctx, httptest.NewRecorder(), 64<<10)
	wait(3, torrent.PiecePriorityNow)
	wait(3, torrent.PiecePriorityNone)
	get(t.Context(), httptest.NewRecorder(), 0)
	get(t.Context(), httptest.NewRecorder(), 64<<10)
	wait(3, torrent.PiecePriorityNow)
	revoke()
	wait(3, torrent.PiecePriorityNone)
}

func TestIdleTimeoutBeforeAndAfterHeaders(t *testing.T) {
	dir, src, data := batch(t)
	c := peers.Client(t, t.TempDir(), false, true, 0)
	s, err := stream.New(c, 200*time.Millisecond).Open(t.Context(), src)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if w := request(t.Context(), s, "GET", ""); w.Code != 504 || w.Body.Len() != 0 {
		t.Fatal(w.Code)
	}
	// Give the swarm one verified piece, then remove the peer before the next GET.
	t.Run("supply prefix", func(t *testing.T) {
		addr := peers.Seed(t, dir, src.Spec, 0)
		c.Torrents()[0].AddPeers([]torrent.PeerInfo{{Addr: torrent.StringAddr(addr), Trusted: true}})
		if w := request(t.Context(), s, "GET", "bytes=0-1"); w.Code != 206 {
			t.Fatal(w.Code)
		}
	})
	srv := httptest.NewServer(s)
	defer srv.Close()
	resp, err := http.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 || !errors.Is(err, io.ErrUnexpectedEOF) || len(b) == 0 || !bytes.Equal(b, data[:len(b)]) {
		t.Fatal(resp.StatusCode, len(b), err)
	}
}

func TestPrepareRejectsStaleCacheAndReleasesSlowCandidate(t *testing.T) {
	cache := t.TempDir()
	var ranked []stream.Source
	for _, value := range []byte{7, 9} {
		file := filepath.Join(t.TempDir(), "same.mp4")
		if err := os.WriteFile(file, bytes.Repeat([]byte{value}, 256<<10), 0600); err != nil {
			t.Fatal(err)
		}
		spec := peers.Spec(t, file, 64<<10)
		if value == 7 {
			dir := filepath.Join(cache, spec.InfoHash.HexString())
			if err := os.Mkdir(dir, 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "same.mp4"), make([]byte, 256<<10), 0600); err != nil {
				t.Fatal(err)
			}
		} else {
			spec.PeerAddrs = []string{peers.Seed(t, file, spec, 0)}
		}
		ranked = append(ranked, stream.Source{Spec: spec})
	}
	c := peers.Client(t, cache, false, true, 0)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	s, err := stream.New(c, 0).Prepare(ctx, ranked)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.File().InfoHash != ranked[1].Spec.InfoHash.HexString() || len(c.Torrents()) != 1 {
		t.Fatal("wrong cache hit or live loser", s.File(), c.Torrents())
	}
	if b := request(ctx, s, "GET", "bytes=0-1").Body.Bytes(); !bytes.Equal(b, []byte{9, 9}) {
		t.Fatal(b)
	}
}

type stalledWriter struct {
	*httptest.ResponseRecorder
	started, interrupted chan struct{}
}

func (w stalledWriter) Write(p []byte) (int, error) {
	close(w.started)
	<-w.interrupted
	return 0, os.ErrDeadlineExceeded
}

func (w stalledWriter) SetWriteDeadline(time.Time) error {
	close(w.interrupted)
	return nil
}

func TestLeaseLossInterruptsBackpressure(t *testing.T) {
	dir, src, _ := batch(t)
	src.Spec.PeerAddrs = []string{peers.Seed(t, dir, src.Spec, 0)}
	c := peers.Client(t, t.TempDir(), false, true, 0)
	e := stream.New(c, time.Second)
	play, err := e.Open(t.Context(), src)
	if err != nil {
		t.Fatal(err)
	}
	defer play.Close()
	srv := httptest.NewServer(play)
	defer srv.Close()
	conn, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(2 * time.Second))
	fmt.Fprint(conn, "GET / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 1\r\n\r\n")
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil || resp.StatusCode != 400 || !resp.Close {
		t.Fatal("stalled request was not rejected", err, resp)
	}
	resp.Body.Close()
	for _, leaseLost := range []bool{false, true} {
		s, err := e.Open(t.Context(), src)
		if err != nil {
			t.Fatal(err)
		}
		w := stalledWriter{httptest.NewRecorder(), make(chan struct{}), make(chan struct{})}
		ctx, cancel := context.WithCancel(t.Context())
		result := make(chan any, 1)
		go func() {
			defer func() { result <- recover() }()
			s.ServeHTTP(w, httptest.NewRequestWithContext(ctx, "GET", "/", nil))
		}()
		select {
		case <-w.started:
		case <-time.After(2 * time.Second):
			cancel()
			t.Fatal("write never started")
		}
		if leaseLost {
			go s.Close()
		} else {
			cancel()
		}
		select {
		case got := <-result:
			if got != http.ErrAbortHandler {
				t.Fatal(got)
			}
		case <-time.After(2 * time.Second):
			cancel()
			t.Fatal("write blocked lease release")
		}
		cancel()
		s.Close()
	}
	if w := request(t.Context(), play, "GET", "bytes=0-1"); w.Code != 206 {
		t.Fatal("other lease lost", w.Code)
	}
}
